#!/usr/bin/env bash
# Each run owns its Docker project, identities, invites and data volumes.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
input=${SINOMO_TEST_BINARY:-$root/target/debug/sinomo}
test -x "$input"
mkdir -p "$root/target/rollout-intent"
artifacts=$(mktemp -d "$root/target/rollout-intent/run-XXXXXXXX")
project="sinomo-intent-$(basename "$artifacts" | tr '[:upper:]' '[:lower:]')"
echo "Rollout evidence: $artifacts"
test -z "$(docker ps -aq --filter "label=com.docker.compose.project=$project")"
strip -o "$artifacts/sinomo" "$input"
docker build -q -f "$root/docker/Dockerfile.dev" -t sinomo-dev-runtime "$root/docker" >/dev/null
python3 - "$root" "$artifacts" <<'PY'
import json, pathlib, sys
root, out = map(pathlib.Path,sys.argv[1:])
services = {}
for node in ('coordinator','worker','deferred'):
    services[node] = {
        'hostname':node,'image':'sinomo-rollout-fixture:local',
        'build':{'context':str(root/'docker'),'dockerfile':'Dockerfile.rollout-intent'},
        'restart':'unless-stopped','mem_limit':'2g','memswap_limit':'2g',
        'environment':{'ROLE':'seed' if node=='coordinator' else 'joiner','NODE_NAME':node,'CLUSTER_NAME':'rollout-fixture',
                       'INTRODUCER':'coordinator:21353','JOIN_INVITE':f'/shared/{node}.invite',
                       'SINOMO_DISABLE_IROH':'1','SINOMO_TEST_FORMATION_OBSERVE':'0'},
        'volumes':[f'{node}-data:/data','invites:/shared',str(out/'sinomo')+':/usr/local/bin/sinomo:ro',
                   str(root/'docker/entrypoint.sh')+':/usr/local/bin/sinomo-node-entrypoint:ro']}
(out/'compose.json').write_text(json.dumps({'services':services,'volumes':{k:{} for k in ['invites',*(n+'-data' for n in services)]}}))
PY
compose=(docker compose -p "$project" -f "$artifacts/compose.json")
cleanup(){ local rc=$?; "${compose[@]}" logs --no-color > "$artifacts/containers.log" 2>&1 || true
    "${compose[@]}" down --volumes --remove-orphans >"$artifacts/teardown.log" 2>&1 || rc=1
    rm -f "$artifacts/sinomo"; exit "$rc"; }
trap cleanup EXIT
run(){ timeout 180 "${compose[@]}" exec -T "$1" /usr/local/bin/sinomo "${@:2}"; }
wait_for(){ local deadline=$((SECONDS+$1)); shift; until "$@"; do (( SECONDS < deadline )) || return 1; sleep 1; done; }
snapshot(){ run "$1" rollout diagnostics --target 127.0.0.1:21353 --json > "$artifacts/$1.json"; }
field(){ python3 - "$artifacts/$1.json" "$2" <<'PY'
import json,sys
r=json.load(open(sys.argv[1]))['targets'][0]['runtime']
print(r['cluster']['node_id'] if sys.argv[2]=='id' else (r['pid'],r['started_at']))
PY
}
joined(){ snapshot "$1" 2>/dev/null && field "$1" id >/dev/null 2>&1; }
"${compose[@]}" up --build -d coordinator > "$artifacts/formation.log" 2>&1
wait_for 60 joined coordinator
for node in worker deferred; do
    run coordinator cluster invite --introducer coordinator:21353 --output "/shared/$node.invite" >/dev/null
    "${compose[@]}" up -d "$node" >> "$artifacts/formation.log" 2>&1
    wait_for 90 joined "$node"
done
for node in worker deferred; do
    wait_for 60 run coordinator cluster promote "$(field "$node" id)" >> "$artifacts/formation.log" 2>&1
done
worker=$(field worker id)
deferred=$(field deferred id)
"${compose[@]}" stop deferred >> "$artifacts/formation.log"
run coordinator rollout preview --skip-local --json > "$artifacts/preview.json"
python3 - "$artifacts/preview.json" "$worker" <<'PYTEST'
import json,sys
p=json.load(open(sys.argv[1]))
w=next(m for m in p['members'] if m['node']==sys.argv[2])
assert p['quorum']==2 and w['remaining_reachable_voters']==1 and 'interrupt' in w['effect'],p
PYTEST
run coordinator rollout cluster --skip-local --binary /usr/local/bin/sinomo --skip-native-modules > "$artifacts/rollout.log" 2>&1 &
job=$!
claimed(){ "${compose[@]}" exec -T worker sh -c 'test -n "$(find /data/rollout/staged/uploads -name activation-started.sobj -print -quit 2>/dev/null)"' 2>/dev/null; }
wait_for 90 claimed
container=$("${compose[@]}" ps -q worker)
docker network disconnect "${project}_default" "$container"
sleep 4
docker network connect --alias worker "${project}_default" "$container"
wait "$job"
run coordinator rollout status --json > "$artifacts/active.json"
id=$(python3 - "$artifacts/active.json" "$worker" "$deferred" <<'PY'
import json,sys
p,=json.load(open(sys.argv[1]))
states={m['node']:m['phase'] for m in p['members']}
assert states=={sys.argv[2]:'verified',sys.argv[3]:'awaiting-inventory'},states
print(p['id'])
PY
)
snapshot worker
generation=$(field worker generation)
"${compose[@]}" start deferred >> "$artifacts/formation.log"
settled(){ run coordinator rollout status --id "$id" --json > "$artifacts/final.json" &&
    python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1]))[0]["state"]!="settled")' "$artifacts/final.json"; }
wait_for 180 settled
run coordinator rollout verify --id "$id" > "$artifacts/verify.log"
snapshot worker
test "$generation" = "$(field worker generation)"
for node in worker deferred; do
    "${compose[@]}" exec -T "$node" sha256sum /usr/local/bin/sinomo /data/bin/sinomo /data/bin/sinomo-shadow > "$artifacts/$node.sha256"
    test "$(cut -d' ' -f1 "$artifacts/$node.sha256" | sort -u | wc -l)" -eq 1
done
"${compose[@]}" exec -T coordinator sh -ec 'test -z "$(find /data/rollout/coordinator/artifacts /data/rollout/coordinator/inputs -type f -print -quit)"'
# Lose an inventoried member after manifests have been saved. Its upload must
# remain eligible under the same ID while the first target finishes.
run coordinator rollout cluster --binary /usr/local/bin/sinomo --skip-native-modules --target "$worker" --target "$deferred" > "$artifacts/prepared-offline.log" 2>&1 &
job=$!
current_claim(){
    current=$(sed -n 's/^rollout \([^ ]*\) saved;.*/\1/p' "$artifacts/prepared-offline.log")
    test -n "$current" && "${compose[@]}" exec -T worker test -f "/data/rollout/staged/uploads/$current-$worker/activation-started.sobj"
}
wait_for 90 current_claim
"${compose[@]}" stop -t 1 deferred
if wait "$job"; then echo "explicit deferred target must report partial failure" >&2; exit 1; fi
run coordinator rollout status --id "$current" --json > "$artifacts/prepared-deferred.json"
python3 - "$artifacts/prepared-deferred.json" "$deferred" <<'PYTEST'
import json,sys
p,=json.load(open(sys.argv[1]))
assert any(m['node']==sys.argv[2] and m['phase']=='ready-to-upload' for m in p['members']),p
PYTEST
snapshot worker
generation=$(field worker generation)
"${compose[@]}" start deferred
id=$current
wait_for 180 settled
run coordinator rollout verify --id "$id" > "$artifacts/prepared-verify.log"
snapshot worker
test "$generation" = "$(field worker generation)"
# Independent repositories can be pending together. A newer revision supersedes
# only its own unstarted work. Returning nodes use the pinned checkout even
# after the operator moves HEAD again.
repo_commit(){
    local repo=$1 version=$2
    "${compose[@]}" exec -T coordinator sh -ec '
        repo=/shared/$1; mkdir -p "$repo/package"
        git -C "$repo" init -q
        printf "{\"module_id\":\"module.fixture.%s\",\"version\":\"%s\"}\n" "$1" "$2" > "$repo/package/sinomo.module.json"
        git -C "$repo" add package
        git -C "$repo" -c user.name=fixture -c user.email=fixture@localhost commit -qm "$2"
    ' sh "$repo" "$version"
}
for repo in alpha beta; do
    repo_commit "$repo" 0.1.0
    for node in worker deferred; do run "$node" module install "/shared/$repo/package" > "$artifacts/$repo-$node-install.txt"; done
done
"${compose[@]}" stop deferred
for repo in alpha beta; do
    repo_commit "$repo" 0.2.0
    run coordinator rollout --repo "/shared/$repo" > "$artifacts/$repo.log" 2>&1
done
run coordinator rollout status --json > "$artifacts/two-active.json"
python3 - "$artifacts/two-active.json" <<'PYTEST'
import json,sys
p=json.load(open(sys.argv[1]))
assert {r['repository'] for r in p}=={'/shared/alpha','/shared/beta'} and len(p)==2,p
PYTEST
if run coordinator rollout resume >"$artifacts/resume-all.log" 2>&1; then
    echo "expected two pending rollouts" >&2; exit 1
fi
python3 - "$artifacts/two-active.json" "$artifacts/resume-all.log" <<'PYTEST'
import json,pathlib,sys
log=pathlib.Path(sys.argv[2]).read_text()
assert all(p['id'] in log for p in json.load(open(sys.argv[1])))
PYTEST
old=$(sed -n 's/^rollout \([^ ]*\) saved;.*/\1/p' "$artifacts/alpha.log")
repo_commit alpha 0.3.0
run coordinator rollout --repo /shared/alpha > "$artifacts/superseding.log" 2>&1
run coordinator rollout status --id "$old" --json > "$artifacts/superseded.json"
python3 - "$artifacts/superseded.json" "$deferred" <<'PYTEST'
import json,sys
p,=json.load(open(sys.argv[1]))
assert p['state']=='settled' and any(m['phase']=='superseded' and m['node']==sys.argv[2] for m in p['members']),p
PYTEST
repo_commit alpha 0.4.0
"${compose[@]}" start deferred
all_finished(){ run coordinator rollout status --json > "$artifacts/all-finished.json" &&
    python3 -c 'import json,sys; sys.exit(json.load(open(sys.argv[1]))!=[])' "$artifacts/all-finished.json"; }
wait_for 180 all_finished
for log in superseding beta; do
    release=$(sed -n 's/^rollout \([^ ]*\) saved;.*/\1/p' "$artifacts/$log.log")
    run coordinator rollout verify --id "$release" > "$artifacts/$log-verify.log"
done
run coordinator rollout resume
for node in worker deferred; do
    run "$node" module list > "$artifacts/$node-modules.txt"
    for repo in alpha beta; do
        module=$(sed -n 's/^module: //p' "$artifacts/$repo-$node-install.txt")
        version=0.2.0; [[ $repo != alpha ]] || version=0.3.0
        grep -F "$module " "$artifacts/$node-modules.txt" | grep -F "state=active version=$version"
    done
done
"${compose[@]}" exec -T coordinator sh -ec 'test -z "$(find /data/rollout/coordinator/artifacts /data/rollout/coordinator/inputs -type f -print -quit)"'
echo "PASS: deferred inventory, lost activation reply, reconnect, independent and superseded releases, pinned repositories, exact binaries, and released payloads"
