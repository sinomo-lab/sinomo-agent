//! Headless visual capture of each tab, rendered with the SUI testing harness.
//!
//! This is a dev tool, not an assertion-heavy test: run it to dump PNGs of the
//! app's tabs to `$SINOMO_APP_SHOTS` (default `/tmp`) for visual inspection.
//!
//! ```sh
//! cargo test -p sinomo-app --test visual -- --ignored --nocapture
//! ```

use sinomo_app::state::Tab;
use sinomo_app::theme::AppThemeMode;
use sinomo_app::{boot, build_runtime};
use sui_testing::TestApp;

#[test]
fn headless_boot_isolated_from_operator_data_dir() {
    let operator_root = sinomo_runtime::local::SinomoDataDir::from_env_or_home()
        .ok()
        .map(|data_dir| data_dir.root());
    let shared = boot(Tab::Sinomo);
    let headless_root = shared.borrow().data_dir.root();

    assert_ne!(
        Some(&headless_root),
        operator_root.as_ref(),
        "headless boot must not read or synchronize the operator's live cluster state"
    );
    assert!(
        headless_root
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("sinomo-app-local-fallback-test-")),
        "headless boot should use a visibly isolated data directory: {headless_root:?}"
    );
}

fn capture(shared: sinomo_app::state::Shared, name: &str) {
    let dir = shots_dir();
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let screenshot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join(format!("sinomo-app-{name}.png"));
    screenshot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

fn shots_dir() -> std::path::PathBuf {
    std::env::var("SINOMO_APP_SHOTS")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir())
}

struct VisualTempDataDir {
    root: std::path::PathBuf,
}

impl Drop for VisualTempDataDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn visual_temp_data_dir(slug: &str) -> (sinomo_runtime::local::SinomoDataDir, VisualTempDataDir) {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time")
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "sinomo-app-visual-{slug}-{}-{unique}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    (
        sinomo_runtime::local::SinomoDataDir::new(root.clone()),
        VisualTempDataDir { root },
    )
}

fn boot_with_visual_data_dir(
    initial_tab: Tab,
    slug: &str,
) -> (sinomo_app::state::Shared, VisualTempDataDir) {
    let (data_dir, cleanup) = visual_temp_data_dir(slug);
    let backend = sinomo_app::backend::Backend::local_fallback_for_data_dir(data_dir);
    let mut state = sinomo_app::state::AppState::ready(backend);
    state.active_tab = initial_tab;
    (sinomo_app::state::Shared::new(state), cleanup)
}

fn boot_settings_with_provider_accounts(
    slug: &str,
) -> (sinomo_app::state::Shared, VisualTempDataDir) {
    let (data_dir, cleanup) = visual_temp_data_dir(slug);
    let backend = sinomo_app::backend::Backend::local_fallback_for_data_dir(data_dir);
    let config = backend.config.clone();
    sinomo_app::backend::config::add_provider_account(
        config.as_ref(),
        "openai",
        "work",
        &fixture_vault_reference("sk-visual-openai"),
        "gpt-5",
        "",
    )
    .expect("seed OpenAI provider");
    sinomo_app::backend::config::add_provider_account(
        config.as_ref(),
        "deepseek",
        "default",
        &fixture_vault_reference("sk-visual-deepseek"),
        "deepseek-v4-flash",
        "",
    )
    .expect("seed DeepSeek provider");
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let mut health = sinomo_lm::LanguageModelProviderHealthConfig::default();
    health.accounts.insert(
        sinomo_lm::provider_health_account_key("openai", "work"),
        sinomo_lm::LanguageModelProviderHealthSnapshot {
            provider: "openai".to_string(),
            account: "work".to_string(),
            checked_at_unix: now - 720,
            last_verified_at_unix: Some(now - 720),
            healthy: true,
            error: None,
            models: vec!["gpt-5".to_string(), "gpt-5-mini".to_string()],
            model_discovery_error: None,
            usage: Some(sinomo_lm::LanguageModelProviderUsage {
                provider: "openai".to_string(),
                plan: Some("Pro".to_string()),
                captured_at_unix: now as u64,
                limits: vec![sinomo_lm::LanguageModelUsageLimit {
                    id: "five-hour".to_string(),
                    name: Some("Five-hour limit".to_string()),
                    scope: None,
                    unlimited: None,
                    allowed: Some(true),
                    exhausted: Some(false),
                    remaining: None,
                    entitlement: None,
                    used_percent: Some(64.0),
                    remaining_percent: Some(36.0),
                    window_seconds: Some(18_000),
                    reset_at_unix: Some(now + 8_040),
                }],
                credits: Some(sinomo_lm::LanguageModelCreditUsage {
                    has_credits: Some(true),
                    unlimited: Some(false),
                    balance: Some("$18.40".to_string()),
                }),
            }),
            usage_error: None,
            stale: false,
        },
    );
    config
        .set(
            sinomo_lm::LM_PROVIDER_HEALTH_CONFIG_KEY,
            serde_json::to_value(health).expect("serialize provider health"),
            sinomo_runtime::config::ConfigWriteTarget::Auto,
        )
        .expect("seed provider health");

    let mut state = sinomo_app::state::AppState::ready(backend);
    state.active_tab = Tab::Settings;
    let shared = sinomo_app::state::Shared::new(state);
    shared.settings_mut().selected = Some(sinomo_app::ui::settings::SettingsSection::Providers);
    (shared, cleanup)
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_tabs() {
    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    for (tab, name) in [
        (Tab::Sinomo, "sinomo"),
        (Tab::Cluster, "cluster"),
        (Tab::Files, "files"),
        (Tab::Settings, "settings"),
    ] {
        let shared = boot(tab);
        shared.borrow_mut().theme_mode = AppThemeMode::Dark;
        capture(shared, name);
    }

    // Light-theme variants to validate the light palette.
    for (tab, name) in [
        (Tab::Sinomo, "sinomo-light"),
        (Tab::Cluster, "cluster-light"),
        (Tab::Settings, "settings-light"),
    ] {
        let shared = boot(tab);
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        capture(shared, name);
    }

    // Void (true-black OLED) variants to validate the border-only elevation.
    for (tab, name) in [
        (Tab::Sinomo, "sinomo-void"),
        (Tab::Cluster, "cluster-void"),
        (Tab::Settings, "settings-void"),
    ] {
        let shared = boot(tab);
        shared.borrow_mut().theme_mode = AppThemeMode::Void;
        capture(shared, name);
    }
}

#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn cluster_node_click_opens_detail_selection() {
    use sinomo_app::backend::cluster::{ClusterNodeInfo, ClusterSnapshot};
    use sinomo_app::ui::cluster::ClusterSelection;

    fn node(id: &str) -> ClusterNodeInfo {
        ClusterNodeInfo {
            node_id: id.to_string(),
            display_name: id.to_string(),
            process: "daemon-main".to_string(),
            node_role: "workstation".to_string(),
            member_role: "voter".to_string(),
            member_state: "voter".to_string(),
            availability: "online".to_string(),
            daemon_version: "test".to_string(),
            commit: None,
            platform: None,
            pid: None,
            address: None,
            bind_address: None,
            rollout: None,
            observed_at: "now".to_string(),
            public_reachable: false,
            endpoints: Vec::new(),
        }
    }

    let shared = boot(Tab::Cluster);
    shared.cluster_mut().snapshot = ClusterSnapshot {
        nodes: vec![node("node-a"), node("node-b"), node("node-c")],
        source: "test".to_string(),
        observed_at: "now".to_string(),
        ..ClusterSnapshot::default()
    };
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle cluster layout");

    click_at(&root, 450.0, 232.0);
    app.run_until_idle().expect("settle detail panel");

    assert_eq!(
        shared.cluster().selected,
        Some(ClusterSelection::Node("node-a".to_string())),
        "clicking a graph node selects it for the floating detail panel"
    );
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_cluster_node_diagnostics() {
    use sinomo_app::backend::cluster::{ClusterEndpointInfo, ClusterNodeInfo, ClusterSnapshot};
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::cluster::ClusterSelection;

    fn node(id: &str, availability: &str, endpoint: &str) -> ClusterNodeInfo {
        ClusterNodeInfo {
            node_id: id.to_string(),
            display_name: "sinomo-node".to_string(),
            process: "daemon-main".to_string(),
            node_role: "workstation".to_string(),
            member_role: "voter".to_string(),
            member_state: "voter".to_string(),
            availability: availability.to_string(),
            daemon_version: "test".to_string(),
            commit: None,
            platform: Some("linux/aarch64".to_string()),
            pid: None,
            address: Some("127.0.0.1:21353".to_string()),
            bind_address: None,
            rollout: None,
            observed_at: "now".to_string(),
            public_reachable: false,
            endpoints: vec![ClusterEndpointInfo {
                endpoint_id: format!("{id}-lan"),
                transport: "lan-tcp".to_string(),
                address: endpoint.to_string(),
                source: "cluster-connectivity".to_string(),
                privacy: "lan".to_string(),
                priority: 10,
                latency_ms: None,
                public_ip: false,
                reachable: availability == "online",
            }],
        }
    }

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Cluster);
    shared.borrow_mut().theme_mode = AppThemeMode::Light;
    {
        let mut cluster = shared.cluster_mut();
        cluster.snapshot = ClusterSnapshot {
            nodes: vec![
                node(
                    "01kr4w089vqgdxpb84t6bq1qxn",
                    "offline",
                    "iroh://e6e7579b45088dc226274eadd8dec9782eb042c1c753ba5be249c96c1c8c0e2e?relay=https://use1-1.relay.no.iroh-canary.iroh.link/",
                ),
                node("01kr3d54d45zkm0p0xgps8k7mt", "online", "10.0.0.5:21353"),
            ],
            source: "daemon connected".to_string(),
            observed_at: "now".to_string(),
            ..ClusterSnapshot::default()
        };
        cluster.selected = Some(ClusterSelection::Node(
            "01kr4w089vqgdxpb84t6bq1qxn".to_string(),
        ));
        cluster.diagnostics_open = true;
    }

    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle()
        .expect("settle cluster diagnostics layout");
    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-cluster-node-diagnostics.png");
    shot.write_png(&path).expect("write png");
    println!(
        "wrote {} ({}x{})",
        path.display(),
        shot.width(),
        shot.height()
    );
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_settings_responsive() {
    use sui::{Event, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    // Wide: master/detail — the section menu stays pinned as a sidebar.
    {
        let runtime = build_runtime(boot(Tab::Settings)).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        capture("settings-wide", &window);
    }

    // Narrow: collapses to a single drill-down column.
    {
        let runtime = build_runtime(boot(Tab::Settings)).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        let root = window.root();

        // Settle the initial (wide) frame before resizing so the resize re-measures cleanly.
        app.run_until_idle().expect("settle initial layout");
        root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
            .expect("resize narrow");
        app.run_until_idle().expect("settle narrow layout");
        capture("settings-narrow-menu", &window);

        // Drill into System through semantics so grouped-menu spacing can evolve safely.
        window
            .get_by_role(sui::SemanticsRole::ListItem)
            .with_name("System")
            .click()
            .expect("open System settings");
        app.run_until_idle().expect("settle drill-in");
        capture("settings-narrow-detail", &window);
    }
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_contextual_size_matrix() {
    use sinomo_app::theme::AppTextScale;
    use sinomo_app::ui::settings::SettingsSection;
    use sui::{Event, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");
    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    let shared = boot(Tab::Settings);
    {
        let mut state = shared.borrow_mut();
        state.text_scale = AppTextScale::Standard;
    }
    shared.settings_mut().selected = Some(SettingsSection::Appearance);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle contextual wide layout");
    app.advance_time(0.5)
        .expect("settle contextual wide entrance animations");
    app.run_until_idle()
        .expect("finish contextual wide animation frame");
    capture("contextual-sizes-settings-wide", &window);

    root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(620.0, 820.0))))
        .expect("resize scaled settings");
    app.run_until_idle()
        .expect("settle contextual narrow layout");
    app.advance_time(0.5)
        .expect("settle contextual narrow entrance animations");
    app.run_until_idle()
        .expect("finish contextual narrow animation frame");
    capture("contextual-sizes-settings-narrow", &window);

    shared.borrow_mut().active_tab = Tab::Sinomo;
    root.dispatch_event(Event::Window(WindowEvent::RedrawRequested))
        .expect("show scaled Chat");
    app.run_until_idle().expect("settle contextual Chat layout");
    capture("contextual-sizes-chat-wide", &window);
    root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(600.0, 820.0))))
        .expect("resize Chat below its compact breakpoint");
    app.run_until_idle().expect("settle compact Chat");
    capture("contextual-sizes-chat-narrow", &window);

    shared.borrow_mut().active_tab = Tab::Files;
    root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(
        1280.0, 720.0,
    ))))
    .expect("resize scaled Files");
    root.dispatch_event(Event::Window(WindowEvent::RedrawRequested))
        .expect("show scaled Files");
    app.run_until_idle().expect("settle large Files layout");
    capture("contextual-sizes-files", &window);

    shared.borrow_mut().active_tab = Tab::Cluster;
    root.dispatch_event(Event::Window(WindowEvent::RedrawRequested))
        .expect("show scaled Cluster");
    app.run_until_idle().expect("settle large Cluster layout");
    capture("contextual-sizes-cluster", &window);
}

/// Deterministic responsive captures for the rebuilt (composed) Settings tab: wide master/detail
/// in dark + light, and the narrow drill-down menu + detail. Sets `selected` directly rather than
/// relying on click coordinates so the captures stay stable as the composed layout evolves.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_settings_composed() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::settings::SettingsSection;
    use sui::{Event, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    // Wide, dark: master/detail with the Providers section showing in the detail pane.
    {
        let shared = boot(Tab::Settings);
        shared.borrow_mut().theme_mode = AppThemeMode::Dark;
        shared.settings_mut().selected = Some(SettingsSection::Providers);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle wide-dark layout");
        capture("settings-composed-wide-dark", &window);
    }

    // Wide, light: the same master/detail restyled live by the theme reader.
    {
        let shared = boot(Tab::Settings);
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        shared.settings_mut().selected = Some(SettingsSection::Appearance);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle wide-light layout");
        capture("settings-composed-wide-light", &window);
    }

    // Narrow menu: the drill-down menu (no section selected).
    {
        let shared = boot(Tab::Settings);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle initial layout");
        window
            .root()
            .dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
            .expect("resize narrow");
        app.run_until_idle().expect("settle narrow menu layout");
        capture("settings-composed-narrow-menu", &window);
    }

    // Narrow detail: drilled into the Connection section (back affordance + detail body).
    {
        let shared = boot(Tab::Settings);
        shared.settings_mut().selected = Some(SettingsSection::System);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle initial layout");
        window
            .root()
            .dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
            .expect("resize narrow");
        app.run_until_idle().expect("settle narrow detail layout");
        capture("settings-composed-narrow-detail", &window);
    }
}

/// Wide master/detail: clicking a sidebar row navigates the detail pane (the inner `SwitchView`
/// relayouts to the newly-selected section, driven by the host's relayout-on-pointer-up).
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn settings_wide_sidebar_navigates() {
    use sinomo_app::ui::settings::SettingsSection;
    use sui::SemanticsRole;

    let shared = boot(Tab::Settings);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle wide layout");
    assert!(
        shared.settings().selected.is_none(),
        "wide layout starts with no explicit selection (defaults to Appearance)"
    );

    window
        .get_by_role(SemanticsRole::ListItem)
        .with_name("Providers")
        .click()
        .expect("open Providers settings");
    app.run_until_idle().expect("settle nav");
    assert_eq!(
        shared.settings().selected,
        Some(SettingsSection::Providers),
        "clicking a sidebar row selects that section"
    );
}

/// Narrow drill-down: clicking a menu row drills into its detail; the back button returns.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn settings_narrow_click_navigates() {
    use sinomo_app::ui::settings::SettingsSection;
    use sui::{Event, SemanticsRole, Size, WindowEvent};

    let shared = boot(Tab::Settings);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");
    root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
        .expect("resize narrow");
    app.run_until_idle().expect("settle narrow");
    assert!(shared.settings().selected.is_none(), "starts at the menu");

    window
        .get_by_role(SemanticsRole::ListItem)
        .with_name("System")
        .click()
        .expect("open System settings");
    app.run_until_idle().expect("settle drill-in");
    assert_eq!(
        shared.settings().selected,
        Some(SettingsSection::System),
        "clicking the System menu row drills in"
    );

    window
        .get_by_role(SemanticsRole::Button)
        .with_name("Settings")
        .click()
        .expect("return to settings menu");
    app.run_until_idle().expect("settle back");
    assert!(
        shared.settings().selected.is_none(),
        "the back button returns to the menu level"
    );
}

#[test]
fn mobile_phone_layout_accepts_touch_navigation() {
    use sui::{Event, SemanticsRole, Size, WindowEvent};

    let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "mobile-phone");
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime_with_frame_budget(runtime, 8).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.pump_frames(2).expect("pump initial layout");
    root.dispatch_event_now(Event::Window(WindowEvent::Resized(Size::new(390.0, 844.0))))
        .expect("resize phone");
    app.pump_frames(8).expect("pump phone layout");

    let snapshot = window.snapshot_now().expect("snapshot phone shell");
    let navigation = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| node.role == SemanticsRole::Button && node.name.as_deref() == Some("Navigate"))
        .expect("compact navigation button semantics");
    touch_at(
        &root,
        navigation.bounds.x() + navigation.bounds.width() / 2.0,
        navigation.bounds.y() + navigation.bounds.height() / 2.0,
    );
    app.pump_frames(8).expect("open compact navigation menu");
    let snapshot = window.snapshot_now().expect("snapshot navigation menu");
    let settings_tab = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::MenuItem && node.name.as_deref() == Some("Settings")
        })
        .expect("Settings navigation item semantics");
    touch_at(
        &root,
        settings_tab.bounds.x() + settings_tab.bounds.width() / 2.0,
        settings_tab.bounds.y() + settings_tab.bounds.height() / 2.0,
    );
    app.pump_frames(8).expect("pump touch tab switch");

    assert_eq!(
        shared.active_tab(),
        Tab::Settings,
        "touching Settings in compact navigation switches the mobile shell content"
    );

    let shot = window
        .capture_screenshot_now()
        .expect("capture phone layout");
    assert_eq!((shot.width(), shot.height()), (390, 844));
}

#[test]
fn shell_tab_focus_ring_is_not_clipped_by_horizontal_scrolling() {
    use sui::{Rect, SemanticsRole};

    let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Cluster, "tab-focus-ring");
    // This test is about the tabbed workspace's title-bar strip.
    shared.set_workspace_mode(sinomo_app::backend::app_config::WorkspaceMode::Tabs);
    // Browser tabs represent open workspaces; pinned navigation is separate.
    shared
        .new_workspace_tab(sinomo_app::state::WorkspaceTabKind::Chat)
        .expect("create a focusable workspace tab");
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle shell layout");

    let before_snapshot = window.snapshot_now().expect("snapshot unfocused shell");
    let tab_bar = before_snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::TabBar && node.name.as_deref() == Some("shell-tabs")
        })
        .expect("shell tab bar semantics");
    let tab_bounds = tab_bar.bounds;
    let before = window
        .capture_screenshot_now()
        .expect("capture unfocused shell");

    click_at(
        &window.root(),
        tab_bounds.x() + tab_bounds.width() / 2.0,
        tab_bounds.y() + tab_bounds.height() / 2.0,
    );
    app.advance_time(0.5).expect("finish focus animation");
    app.run_until_idle().expect("paint focused shell tabs");
    let after = window
        .capture_screenshot_now()
        .expect("capture focused shell");

    let focus_outset_band = Rect::new(
        tab_bounds.x(),
        (tab_bounds.y() - 4.0).max(0.0),
        tab_bounds.width(),
        4.0,
    );
    let changed_pixels = pixel_diff_in_rect(&before, &after, focus_outset_band);
    assert!(
        changed_pixels > 8,
        "focused TabBar must paint above the horizontal ScrollView viewport; \
         changed_pixels={changed_pixels}, tab_bounds={tab_bounds:?}"
    );
}

#[test]
fn shell_tabs_remain_painted_while_files_context_menu_is_open() {
    use sinomo_app::ui::files::FilesSourceKind;
    use sinomo_client::SifsEntry;
    use sui::SemanticsRole;

    let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Files, "files-menu-tabs");
    // This test is about the tabbed workspace's title-bar strip.
    shared.set_workspace_mode(sinomo_app::backend::app_config::WorkspaceMode::Tabs);
    let fixture_root = shared
        .borrow()
        .data_dir
        .root()
        .join("files-context-fixture");
    std::fs::create_dir_all(&fixture_root).expect("create files context fixture");
    let first_path = fixture_root.join("first.txt");
    let second_path = fixture_root.join("second.txt");
    std::fs::write(&first_path, b"first").expect("write first file");
    std::fs::write(&second_path, b"second").expect("write second file");
    {
        let mut files = shared.files_mut();
        files.source = FilesSourceKind::Local;
        files.loaded = true;
        files.loading = false;
        files.error = None;
        files.path = fixture_root.to_string_lossy().into_owned();
        files.entries = vec![
            SifsEntry {
                name: "first.txt".to_string(),
                path: first_path.to_string_lossy().into_owned(),
                is_dir: false,
                is_link: false,
                size: Some(5),
            },
            SifsEntry {
                name: "second.txt".to_string(),
                path: second_path.to_string_lossy().into_owned(),
                is_dir: false,
                is_link: false,
                size: Some(6),
            },
        ];
        files.entries_total_count = 2;
        files.selected = Some(0);
    }
    shared.publish_files_signals();
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle files shell");

    let snapshot = window.snapshot_now().expect("snapshot files shell");
    let tab_bar = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::TabBar && node.name.as_deref() == Some("shell-tabs")
        })
        .expect("shell tab bar semantics");
    let file = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::ListItem && node.name.as_deref() == Some("second.txt")
        })
        .expect("seeded file row semantics");
    let tab_region = tab_bar.bounds.inflate(4.0, 4.0);
    let before = window
        .capture_screenshot_now()
        .expect("capture closed files context menu");

    right_click_at(
        &window.root(),
        file.bounds.x() + file.bounds.width() / 2.0,
        file.bounds.y() + file.bounds.height() / 2.0,
    );
    app.advance_time(0.5)
        .expect("finish context-menu animation");
    app.run_until_idle().expect("paint files context menu");
    assert_eq!(
        shared.files().selected,
        Some(1),
        "right click must reach the second file row at {:?}",
        file.bounds
    );
    let expanded = window.snapshot_now().expect("snapshot files context menu");
    assert!(
        expanded.accessibility.nodes.iter().any(|node| {
            node.role == SemanticsRole::MenuItem && node.name.as_deref() == Some("Open")
        }),
        "right click should open the Files context menu"
    );
    let after = window
        .capture_screenshot_now()
        .expect("capture open files context menu");

    assert_eq!(
        pixel_diff_in_rect(&before, &after, tab_region),
        0,
        "opening a ContextMenu must not clear or repaint the shell tab strip"
    );
}

fn click_at(root: &sui_testing::Locator, x: f32, y: f32) {
    use sui::{Event, Point, PointerButton, PointerButtons, PointerEvent, PointerEventKind};
    let pos = Point::new(x, y);
    root.dispatch_event(Event::Pointer(PointerEvent::new(
        PointerEventKind::Move,
        pos,
    )))
    .expect("move");
    let mut down = PointerEvent::new(PointerEventKind::Down, pos);
    down.button = Some(PointerButton::Primary);
    down.buttons = PointerButtons::new(1);
    root.dispatch_event(Event::Pointer(down)).expect("down");
    let mut up = PointerEvent::new(PointerEventKind::Up, pos);
    up.button = Some(PointerButton::Primary);
    root.dispatch_event(Event::Pointer(up)).expect("up");
}

fn touch_at(root: &sui_testing::Locator, x: f32, y: f32) {
    use sui::{
        Event, Point, PointerButton, PointerButtons, PointerEvent, PointerEventKind, PointerKind,
    };
    let pos = Point::new(x, y);
    let mut down = PointerEvent::new(PointerEventKind::Down, pos);
    down.pointer_id = 1;
    down.pointer_kind = PointerKind::Touch;
    down.button = Some(PointerButton::Primary);
    down.buttons = PointerButtons::new(1);
    root.dispatch_event_now(Event::Pointer(down))
        .expect("touch down");
    let mut up = PointerEvent::new(PointerEventKind::Up, pos);
    up.pointer_id = 1;
    up.pointer_kind = PointerKind::Touch;
    up.button = Some(PointerButton::Primary);
    root.dispatch_event_now(Event::Pointer(up))
        .expect("touch up");
}

fn refresh_visual_layout(window: &sui_testing::TestWindow) {
    use sui::{Event, Size, WindowEvent};

    window
        .dispatch_event_now(Event::Window(WindowEvent::Resized(Size::new(
            1280.0, 720.0,
        ))))
        .expect("refresh visual layout");
    window.run_until_idle().expect("settle refreshed layout");
}

fn seed_chat_providers(shared: &sinomo_app::state::Shared) {
    use sinomo_app::backend::chat_engine::ProviderSummary;

    let mut chat = shared.chat_mut();
    chat.providers = vec![
        ProviderSummary {
            shared_account_id: None,
            id: "openai".to_string(),
            account: "default".to_string(),
            name: "OpenAI".to_string(),
            models: vec!["gpt-4o".to_string(), "gpt-4o-mini".to_string()],
            capabilities: sinomo_app::backend::config::provider_capabilities("openai"),
        },
        ProviderSummary {
            shared_account_id: None,
            id: "anthropic".to_string(),
            account: "default".to_string(),
            name: "Anthropic".to_string(),
            models: vec!["claude-opus".to_string(), "claude-sonnet".to_string()],
            capabilities: sinomo_app::backend::config::provider_capabilities("anthropic"),
        },
    ];
    chat.provider_idx = 0;
    chat.model_idx = 0;
    chat.models_loading = false;
}

fn seed_healthy_chat_runtime(shared: &sinomo_app::state::Shared) {
    use sinomo_app::backend::chat_engine::RuntimeInfo;

    let mut chat = shared.chat_mut();
    chat.info = RuntimeInfo {
        agent: "main-agent".to_string(),
        provider: "openai".to_string(),
        model: "gpt-4o".to_string(),
        account: Some("default".to_string()),
        effort: None,
    };
    chat.notice = None;
    chat.activity.clear();
}

fn open_chat_provider_select(window: &sui_testing::TestWindow) -> sui::Rect {
    use sui::SemanticsRole;

    window
        .get_by_role(SemanticsRole::Button)
        .with_name("gpt-4o")
        .click()
        .expect("open model selector");

    window
        .get_by_role(SemanticsRole::ComboBox)
        .with_name("chat-provider")
        .click()
        .expect("open provider select");

    let snapshot = window
        .snapshot()
        .expect("snapshot after opening provider select");
    let provider = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::ComboBox && node.name.as_deref() == Some("chat-provider")
        })
        .expect("provider select semantics");
    assert_eq!(
        provider.state.expanded,
        Some(true),
        "provider Select must be expanded before dropdown capture"
    );
    let provider_bounds = provider.bounds;
    window
        .advance_time(sui::DefaultTheme::default().motion.entrance_duration() + 0.01)
        .expect("settle provider select entrance animation");
    provider_bounds
}

/// Deterministic captures for the rebuilt (composed) Files tab: the root listing + empty inspector
/// in dark and light, a selected-entry state with the inspector populated, and narrow widths where
/// the inspector collapses away. Drives selection via the public `FilesState::selected` field and a
/// pointer click for navigation, so the captures stay stable as the composed layout evolves.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_files_composed() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_client::{SifsEntry, SifsObjectDetails, SifsObjectHealth, SifsPinDetails};
    use sui::{Event, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    let seed_listing = |shared: &sinomo_app::state::Shared| {
        let mut files = shared.files_mut();
        files.loaded = true;
        files.loading = false;
        files.error = None;
        files.clustered = true;
        files.node_id = "node-desktop-a".to_string();
        files.path = "/services".to_string();
        files.entries = vec![
            SifsEntry {
                name: "logs".to_string(),
                path: "/services/logs".to_string(),
                is_dir: true,
                is_link: false,
                size: None,
            },
            SifsEntry {
                name: "artifact.bin".to_string(),
                path: "/services/artifact.bin".to_string(),
                is_dir: false,
                is_link: false,
                size: Some(4_194_304),
            },
            SifsEntry {
                name: "release-notes.md".to_string(),
                path: "/services/release-notes.md".to_string(),
                is_dir: false,
                is_link: false,
                size: Some(8_192),
            },
        ];
        files.selected = None;
        files.selected_details = None;
        files.details_loading = false;
        files.details_error = None;
    };

    let seed_selected_file = |shared: &sinomo_app::state::Shared| {
        seed_listing(shared);
        let mut files = shared.files_mut();
        files.selected = Some(1);
        files.selected_details = Some(SifsObjectDetails {
            file_system_id: "sifs".to_string(),
            object_id: "obj-artifact-bin".to_string(),
            path: "/services/artifact.bin".to_string(),
            kind: "file".to_string(),
            version: "version-42".to_string(),
            content_hash: Some("sha256:8df4e83a7f2d0c1b".to_string()),
            size_bytes: Some(4_194_304),
            link_count: 1,
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            accessed_at_unix_nanos: 1_766_000_000_000_000_000,
            modified_at_unix_nanos: 1_766_000_030_000_000_000,
            created_at_unix_nanos: 1_766_000_000_000_000_000,
            changed_at_unix_nanos: 1_766_000_030_000_000_000,
            policy: "replicated-eventual".to_string(),
            current_locations: vec!["node-desktop-a".to_string(), "node-home-server".to_string()],
            local_pins: vec![SifsPinDetails {
                pinned_by_node_id: "node-desktop-a".to_string(),
                mode: "content".to_string(),
                created_at_unix_nanos: Some(1_766_000_040_000_000_000),
            }],
            metadata_shard: None,
            placement: None,
            health: Some(SifsObjectHealth {
                agent_state: "healthy".to_string(),
                version_count: 1,
                receipt_count: 2,
                intent_count: 0,

                pending_repair_count: 0,
                missing_replica_nodes: Vec::new(),
            }),
        });
    };

    // Dark: root listing + empty inspector ("Select a file to see its SIFS placement.").
    {
        let shared = boot(Tab::Files);
        seed_listing(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle files-dark layout");
        capture("files-composed-dark", &window);
    }

    // Light: the same root listing restyled live by the theme reader.
    {
        let shared = boot(Tab::Files);
        seed_listing(&shared);
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle files-light layout");
        capture("files-composed-light", &window);
    }

    // Selected entry: pick a file so the inspector populates placement and pin panels.
    {
        let shared = boot(Tab::Files);
        seed_selected_file(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle files-selected layout");
        capture("files-composed-selected", &window);
    }

    // Narrow: collapse to a list-only column (the inspector is hidden below WIDE_THRESHOLD).
    {
        let shared = boot(Tab::Files);
        seed_listing(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle initial layout");
        window
            .root()
            .dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
            .expect("resize narrow");
        app.run_until_idle().expect("settle narrow layout");
        capture("files-composed-narrow", &window);
    }

    // Narrow selected: row actions must stay reachable when the inspector is hidden.
    {
        let shared = boot(Tab::Files);
        seed_selected_file(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle initial selected layout");
        window
            .root()
            .dispatch_event(Event::Window(WindowEvent::Resized(Size::new(520.0, 720.0))))
            .expect("resize narrow selected");
        app.run_until_idle().expect("settle narrow selected layout");
        capture("files-composed-narrow-selected", &window);
    }
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_files_nav() {
    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");
    let runtime = build_runtime(boot(Tab::Files)).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();

    // First directory row sits just below the breadcrumb in the content area.
    click_at(&root, 120.0, 116.0);

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-files-nav.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_typing() {
    use sui::{Event, KeyState, KeyboardEvent, SemanticsRole};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    // Focus the composer input through semantics (stable as the layout evolves),
    // then type a message.
    window
        .get_by_role(SemanticsRole::TextInput)
        .with_name("chat-input")
        .click()
        .expect("focus composer input");

    for key in [
        "H", "e", "l", "l", "o", " ", "S", "i", "n", "o", "m", "o", ",", " ", "w", "h", "a", "t",
        " ", "i", "s", " ", "S", "I", "F", "S", "?",
    ] {
        root.dispatch_event(Event::Keyboard(KeyboardEvent::new(key, KeyState::Pressed)))
            .expect("key");
    }

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-typing.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_dropdown() {
    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle initial layout");

    let before = window
        .capture_screenshot()
        .expect("capture before dropdown");

    // Open the provider selector chip through semantics so the capture stays stable as layout moves.
    let provider_bounds = open_chat_provider_select(&window);

    let shot = window.capture_screenshot().expect("capture screenshot");
    assert_provider_dropdown_visible(&before, &shot, provider_bounds, 2);
    let path = dir.join("sinomo-app-chat-dropdown.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn new_chat_row_clears_visible_transcript() {
    use sinomo_app::ui::chat::ChatMessage;
    use sui::SemanticsRole;

    let shared = boot(Tab::Sinomo);
    {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("Keep this out of the next chat"),
            ChatMessage::model("Old answer"),
        ];
        chat.input = "discarded draft".to_string();
        chat.cursor = chat.input.len();
        chat.notice = Some("old notice".to_string());
    }

    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle chat layout");

    window
        .get_by_role(SemanticsRole::Button)
        .with_name("New chat")
        .click()
        .expect("click New chat row");
    app.run_until_idle().expect("settle after New chat");

    let chat = shared.chat();
    assert!(chat.messages.is_empty(), "New chat clears visible messages");
    assert!(chat.input.is_empty(), "New chat clears the composer draft");
    assert!(chat.notice.is_none(), "New chat clears the visible notice");
}

/// The Providers settings section: per-provider cards (enabled toggle, API key, default model,
/// base URL, reasoning effort).
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_providers_settings() {
    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let (shared, _cleanup) = boot_settings_with_provider_accounts("providers-settings");
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle providers layout");
    window
        .root()
        .dispatch_event(sui::Event::Window(sui::WindowEvent::Resized(
            sui::Size::new(1280.0, 1080.0),
        )))
        .expect("resize provider capture");
    app.run_until_idle().expect("settle tall provider layout");

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-settings-providers.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// The device-login providers (codex / github-copilot): captured in a tall window so the
/// Authentication row (status + Sign-in button) is visible, not just the API-key providers.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_providers_device_login() {
    use sinomo_app::ui::settings::SettingsSection;
    use sui::{Event, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Settings);
    shared.settings_mut().selected = Some(SettingsSection::Providers);
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle providers layout");
    window
        .root()
        .dispatch_event(Event::Window(WindowEvent::Resized(Size::new(
            1280.0, 1660.0,
        ))))
        .expect("resize tall");
    app.run_until_idle().expect("settle tall layout");

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-providers-devicelogin.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// The Advanced settings section: the generic, type-aware editor listing every `sinomo-config`
/// key (bool → toggle, others → click-to-edit value).
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_advanced_settings() {
    use sinomo_app::ui::settings::SettingsSection;

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Settings);
    shared.settings_mut().selected = Some(SettingsSection::Configuration);
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle advanced layout");

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-settings-advanced.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// The schema-backed Advanced settings editor, expanded on a module runtime config row. This
/// exercises the SUI semantics/debug path for field-driven config rendering.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_advanced_settings_schema_expanded() {
    use sinomo_app::backend::Backend;
    use sinomo_app::ui::settings::SettingsSection;
    use sinomo_runtime::config::ConfigWriteTarget;
    use sui::{Event, SemanticsRole, Size, WindowEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let (data_dir, _cleanup) = visual_temp_data_dir("advanced-schema");
    let backend = Backend::local_fallback_for_data_dir(data_dir);
    backend
        .config
        .set(
            sinomo_runtime::module::MODULE_NODE_CONFIG_KEY,
            serde_json::json!({
                "modules": {
                    "observe": { "enabled": true },
                    "wasix": { "enabled": false }
                }
            }),
            ConfigWriteTarget::Local,
        )
        .expect("seed module config");
    let mut state = sinomo_app::state::AppState::ready(backend);
    state.active_tab = Tab::Settings;
    let shared = sinomo_app::state::Shared::new(state);
    shared.settings_mut().selected = Some(SettingsSection::Configuration);

    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle advanced layout");
    root.dispatch_event(Event::Window(WindowEvent::Resized(Size::new(
        1280.0, 1500.0,
    ))))
    .expect("resize tall");
    app.run_until_idle().expect("settle tall advanced layout");

    let snapshot = window.snapshot().expect("advanced schema snapshot");
    let edit_fields = snapshot
        .accessibility
        .nodes
        .iter()
        .filter(|node| {
            node.role == SemanticsRole::Button && node.name.as_deref() == Some("Edit fields")
        })
        .collect::<Vec<_>>();
    assert!(
        edit_fields.len() >= 2,
        "expected both module config schema disclosure buttons"
    );
    let node_override_button = edit_fields[1];
    click_at(
        &root,
        node_override_button.bounds.x() + node_override_button.bounds.width() / 2.0,
        node_override_button.bounds.y() + node_override_button.bounds.height() / 2.0,
    );
    app.run_until_idle().expect("settle expanded schema fields");

    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-settings-advanced-schema-expanded.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// The non-blocking launch: the window opens in a *connecting* state (loading screen), then a
/// background thread's external wake transitions it to the interactive tabs. Asserts the wake
/// mechanism actually drives the UI to ready — not just a screenshot dump.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_connecting_then_ready() {
    use sinomo_app::backend::Backend;
    use sinomo_app::state::{AppState, ConnectEvent, ReadyState, Shared};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    // Launch in the connecting phase: no backend yet, a live status line on a loading screen.
    let shared = Shared::new(AppState::connecting());
    shared.borrow_mut().status = "Starting a local daemon…".to_string();
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let commands = runtime.command_sender();
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle connecting layout");
    assert!(!shared.is_ready(), "app starts in the connecting phase");
    {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join("sinomo-app-connecting.png");
        shot.write_png(&path).expect("write png");
        println!("wrote {}", path.display());
    }

    // The backend arrives: queue the Connected event and wake the window controller, matching the
    // scheduler-only signal used by the connect thread.
    let (tx, rx) = std::sync::mpsc::channel();
    shared.borrow_mut().connect_rx = Some(rx);
    tx.send(ConnectEvent::Connected(Box::new(ReadyState::build(
        Backend::local_fallback(),
    ))))
    .expect("queue connected");
    commands.wake();
    app.run_until_idle().expect("settle ready layout");

    assert!(
        shared.is_ready(),
        "the controller wake should drain the connect channel and make the app ready"
    );
    let shot = window.capture_screenshot().expect("capture screenshot");
    let path = dir.join("sinomo-app-connected.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// The composed `TabBar` drives the active tab and the Shell relayouts the content to the
/// newly-selected tab. Clicking the "Settings" tab in the strip must flip `active_tab` (the TabBar
/// `on_change` writeback) AND swap the visible content (the Shell's diff-on-redraw relayout, which
/// re-measures/arranges the content `SwitchView`'s newly-active child) — the same behavior the old
/// hand-painted `switch_to` provided.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn shell_tabbar_switches_tab_and_relayouts_content() {
    use sinomo_app::state::Tab;
    use sui::SemanticsRole;

    let shared = boot(Tab::Sinomo);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle initial layout");
    assert_eq!(shared.active_tab(), Tab::Sinomo, "starts on the chat tab");

    let before = window.capture_screenshot().expect("capture before");
    let root = window.root();
    let snapshot = window.snapshot().expect("snapshot initial shell");
    let tab_bar = snapshot
        .accessibility
        .nodes
        .iter()
        .find(|node| {
            node.role == SemanticsRole::TabBar && node.name.as_deref() == Some("shell-tabs")
        })
        .expect("shell tab bar semantics");
    assert_eq!(
        tab_bar.value,
        Some(sui::SemanticsValue::Text("Chat".to_string()))
    );

    click_at(
        &root,
        tab_bar.bounds.max_x() - 42.0,
        tab_bar.bounds.y() + tab_bar.bounds.height() / 2.0,
    );
    app.run_until_idle().expect("settle tab switch");

    assert_eq!(
        shared.active_tab(),
        Tab::Settings,
        "clicking the Settings tab in the TabBar flips the active tab"
    );

    let after = window.capture_screenshot().expect("capture after");
    let diff = pixel_diff(&before, &after);
    assert!(
        diff > 0,
        "switching tabs must relayout the content to the newly-selected tab's view; got {diff} \
         changed pixels"
    );
}

/// Deterministic captures for the rebuilt (composed) Shell chrome: the ready shell in dark + light
/// (showing the composed `TabBar` tab strip, the elevated/hairlined title bar, and the status pill),
/// plus a title-bar close-up crop. The Shell is a custom widget hosting the chrome as child pods; the
/// content below is whichever tab's view — here the chrome is what we're inspecting. Captures land in
/// `target/shots` so the paths are stable.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_shell_chrome() {
    use sinomo_app::theme::AppThemeMode;
    use sui::Rect;

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let write = |shot: &sui_testing::Screenshot, name: &str| {
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    // Ready shell, dark: TabBar tab strip + elevated title bar + status pill over the tab content.
    {
        let shared = boot(Tab::Sinomo);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle shell-dark layout");
        let shot = window.capture_screenshot().expect("capture screenshot");
        write(&shot, "shell-ready-dark");
        // Title-bar close-up (top strip): the brand mark, TabBar, status pill + the bar shadow.
        let bar = shot
            .crop(Rect::new(0.0, 0.0, shot.width() as f32, 56.0))
            .expect("crop title bar");
        write(&bar, "shell-titlebar-dark");
    }

    // Ready shell, light: the same chrome restyled live by the theme reader.
    {
        let shared = boot(Tab::Sinomo);
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle shell-light layout");
        let shot = window.capture_screenshot().expect("capture screenshot");
        write(&shot, "shell-ready-light");
        let bar = shot
            .crop(Rect::new(0.0, 0.0, shot.width() as f32, 56.0))
            .expect("crop title bar");
        write(&bar, "shell-titlebar-light");
    }
}

/// Captures the composed health-and-recovery popover with an actionable issue. This specifically
/// guards the stock `Popover` + `ScrollView` composition against intrinsic-height regressions.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_health_center() {
    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    // Open the health trigger through its stable popover semantics. Startup may surface an
    // additional backend issue, so the visible issue count is intentionally not hard-coded.
    let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Files, "health-center");
    {
        let mut files = shared.files_mut();
        files.loaded = true;
        files.loading = false;
        files.error = Some("device authorization was denied".to_string());
    }
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    app.run_until_idle().expect("settle health center trigger");
    window
        .get_by_role(sui::SemanticsRole::Popover)
        .with_name("Health and recovery")
        .get_by_role(sui::SemanticsRole::Button)
        .click()
        .expect("open health center");
    app.run_until_idle().expect("settle health center popover");
    app.advance_time(0.5)
        .expect("settle health center entrance animation");
    app.run_until_idle()
        .expect("finish health center animation frame");
    window
        .root()
        .dispatch_event(sui::Event::Window(sui::WindowEvent::RedrawRequested))
        .expect("repaint settled health center");
    app.run_until_idle().expect("finish health center repaint");

    let shot = window.capture_screenshot().expect("capture health center");
    let path = dir.join("sinomo-app-health-center.png");
    shot.write_png(&path).expect("write health center png");
    println!(
        "wrote {} ({}x{})",
        path.display(),
        shot.width(),
        shot.height()
    );
}

/// Deterministic captures for the rebuilt (composed) Chat tab: the empty state in dark + light, a
/// populated transcript with a few message bubbles, a mid-stream state (partial agent reply +
/// "thinking…" indicator), and the provider selector open. The transcript is seeded directly via
/// the public `ChatState.messages` field so the captures stay independent of any live model backend.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_composed() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::{
        ChatMessage, ChatToolActivity, ChatWorkTrace, ChatWorkTraceEntry, ConversationKind,
        SessionRef,
    };
    use sui::SemanticsRole;

    // Write these alongside the other shots, but also mirror them under `target/shots` so they are
    // easy to find regardless of the SINOMO_APP_SHOTS override.
    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    // A small helper to seed a sample transcript.
    let seed_conversation = |shared: &sinomo_app::state::Shared| {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("What is SIFS and how does replication work across cluster nodes?"),
            ChatMessage::model(
                "SIFS is Sinomo's distributed filesystem. Objects are content-addressed and \
                       placed on nodes by a placement policy; when you join a cluster, replicas are \
                       spread across members so a single node failure never loses data.",
            ),
            ChatMessage::user("Can I tune the replication factor?"),
            ChatMessage::model(
                "Yes — the replication factor is part of the placement policy and can be set \
                       per-path once the node is clustered.",
            ),
        ];
        chat.stick_bottom = true;
        chat.scroll = f32::MAX;
    };

    let seed_sidebar_sessions = |shared: &sinomo_app::state::Shared| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time")
            .as_secs() as i64;
        let mut chat = shared.chat_mut();
        chat.sessions = vec![
            SessionRef {
                id: "visual-roadmap-review".to_string(),
                title: "Roadmap review".to_string(),
                kind: ConversationKind::Chat,
                updated_unix: now - 5 * 60,
                participant_count: 1,
                participant_names: Vec::new(),
            },
            SessionRef {
                id: "visual-release-triage".to_string(),
                title: "Release triage".to_string(),
                kind: ConversationKind::Channel,
                updated_unix: now - 2 * 60 * 60,
                participant_count: 2,
                participant_names: vec!["main-agent".to_string(), "coding-agent".to_string()],
            },
            SessionRef {
                id: "visual-provider-setup".to_string(),
                title: "Provider setup notes".to_string(),
                kind: ConversationKind::Chat,
                updated_unix: now - 26 * 60 * 60,
                participant_count: 1,
                participant_names: Vec::new(),
            },
        ];
        chat.session_id = "visual-roadmap-review".to_string();
        chat.models_loading = false;
    };

    // Empty state, dark: "Chat with {agent}" + hint.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-empty-dark");
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle chat-empty-dark layout");
        capture("chat-composed-empty-dark", &window);
    }

    // Empty state, light: the same restyled live by the theme reader.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-empty-light");
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle chat-empty-light layout");
        capture("chat-composed-empty-light", &window);
    }

    // Sidebar sessions: several chats plus a channel, with the compact row treatment visible.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-sidebar-sessions");
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle chat-sidebar-sessions layout");
        seed_sidebar_sessions(&shared);
        refresh_visual_layout(&window);
        capture("chat-composed-sidebar-sessions", &window);
    }

    // Populated transcript: a few user/agent bubbles, not streaming.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-messages");
        seed_conversation(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle chat-messages layout");
        capture("chat-composed-messages", &window);
    }

    // Code-editing transcript: markdown answer blocks, highlighted code, and tool-call expanders
    // seeded from a file-editing patch.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-code-editing");
        {
            let mut chat = shared.chat_mut();
            chat.messages = vec![
                ChatMessage::user("Refactor the chat transcript renderer and show the patch."),
                ChatMessage::model(
                    "## Renderer plan\n\n- Parse assistant markdown into blocks\n- Keep tool activity grouped\n- Highlight code fences\n\n```rust\nfn render_block(kind: BlockKind) {}\n```",
                ),
            ];
            let patch = "*** Begin Patch\n*** Update File: crates/sinomo-app/src/ui/chat.rs\n@@\n-plain text\n+markdown blocks\n*** End Patch\n";
            let input = serde_json::to_string_pretty(&serde_json::json!({ "patch": patch }))
                .expect("serialize visual patch input");
            chat.messages[1].work_trace = Some(ChatWorkTrace::from_entries(
                [
                    ChatToolActivity {
                        credential_request: None,
                        tool_call_id: None,
                        step_index: 0,
                        call_index: Some(0),
                        call_id: Some("visual_apply_patch".to_string()),
                        tool: "apply_patch".to_string(),
                        input,
                        input_preview: "patch chat renderer".to_string(),
                        status: "completed".to_string(),
                        process_command: Some("apply_patch".to_string()),
                        process_status: Some("completed".to_string()),
                        exit_code: Some(0),
                        elapsed_ms: Some(18),
                        stdout: "patched 1 file".to_string(),
                        stderr: String::new(),
                        output_files: Vec::new(),
                    },
                    ChatToolActivity {
                        credential_request: None,
                        tool_call_id: None,
                        step_index: 1,
                        call_index: Some(0),
                        call_id: Some("visual_cargo_test".to_string()),
                        tool: "exec_command".to_string(),
                        input: "{\"cmd\":\"cargo test -p sinomo-app chat_render\"}".to_string(),
                        input_preview: "cargo test -p sinomo-app chat_render".to_string(),
                        status: "running".to_string(),
                        process_command: None,
                        process_status: None,
                        exit_code: None,
                        elapsed_ms: None,
                        stdout: String::new(),
                        stderr: String::new(),
                        output_files: Vec::new(),
                    },
                ]
                .into_iter()
                .map(ChatWorkTraceEntry::Tool)
                .collect(),
            ));
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle chat-code-editing layout");
        capture("chat-composed-code-editing", &window);
    }

    // Populated transcript with the DEFAULT provider's models already loaded (Issue 2): the model
    // selector shows a real model, not the "No models" placeholder. Models are normally fetched
    // async at construction; here we seed a default provider + its model list directly so the
    // capture is deterministic and shows the populated picker.
    {
        use sinomo_app::backend::chat_engine::ProviderSummary;
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-models-loaded");
        seed_conversation(&shared);
        {
            let mut chat = shared.chat_mut();
            chat.providers = vec![ProviderSummary {
                shared_account_id: None,
                id: "anthropic".to_string(),
                account: "default".to_string(),
                name: "Anthropic".to_string(),
                models: vec![
                    "claude-opus-4".to_string(),
                    "claude-sonnet-4".to_string(),
                    "claude-haiku-4".to_string(),
                ],
                capabilities: sinomo_app::backend::config::provider_capabilities("anthropic"),
            }];
            chat.provider_idx = 0;
            chat.model_idx = 0;
            chat.models_loading = false;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle chat-models-loaded layout");
        capture("chat-composed-messages-models", &window);
    }

    // Streaming: a partial agent reply with the "thinking…" indicator and the Send button swapped
    // for a Spinner.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-streaming");
        {
            let mut chat = shared.chat_mut();
            chat.messages = vec![
                ChatMessage::user("Summarize how the placement policy chooses nodes."),
                ChatMessage::model(
                    "The placement policy hashes the object key and walks the node ring, \
                           selecting the first healthy members up to the replication factor. It \
                           prefers",
                ),
            ];
            chat.streaming = true;
            chat.notice = Some("thinking…".to_string());
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle chat-streaming layout");
        capture("chat-composed-streaming", &window);
    }

    // Provider/model selector open: seed a couple of providers + models so the menu has options,
    // then open the provider Select through semantics so the capture follows the widget identity
    // instead of a fragile coordinate.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-selector");
        seed_conversation(&shared);
        seed_chat_providers(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle chat-selector layout");
        open_chat_provider_select(&window);
        capture("chat-composed-selector-open", &window);
    }

    // Chat edit popup: open through the row's semantic edit button so the capture covers the
    // rename/delete surface without relying on hover coordinates.
    {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, "chat-edit");
        shared.borrow_mut().theme_mode = AppThemeMode::Light;
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle chat-edit layout");
        seed_chat_providers(&shared);
        seed_healthy_chat_runtime(&shared);
        {
            let mut chat = shared.chat_mut();
            let session_id = "visual-chat-edit".to_string();
            chat.sessions = vec![SessionRef {
                id: session_id.clone(),
                title: "Roadmap review".to_string(),
                kind: ConversationKind::Chat,
                updated_unix: 1,
                participant_count: 1,
                participant_names: Vec::new(),
            }];
            chat.session_id = session_id;
            chat.models_loading = false;
        }
        refresh_visual_layout(&window);
        window
            .get_by_role(SemanticsRole::Button)
            .with_name("Edit Roadmap review")
            .click()
            .expect("open edit dialog");
        app.run_until_idle().expect("settle edit dialog");
        capture("chat-composed-edit-dialog", &window);
    }

    // Channel edit popup: seed a real channel in an isolated SIFS data dir so the dialog shows the
    // editable agent list without mutating the operator's channel index during a visual capture.
    {
        use sinomo_agent::{AgentChannel, AgentChannelStore};
        use sinomo_cli::app_api::SifsAgentChannelStore;
        use sinomo_runtime::events::SessionId;

        let (shared, _visual_data_dir_cleanup) =
            boot_with_visual_data_dir(Tab::Sinomo, "channel-edit");
        let data_dir = shared.borrow().data_dir.clone();
        let channel_id = SessionId::generate();
        let mut channel = AgentChannel::new_channel(channel_id.clone(), "Release triage");
        channel.ensure_participant("main-agent", "main-agent");
        channel.ensure_participant("coding-agent", "coding-agent");
        let store = SifsAgentChannelStore::open(&data_dir).expect("open channel store");
        store.save_channel(&channel).expect("save visual channel");
        let stored = SifsAgentChannelStore::open(&data_dir)
            .expect("reopen channel store")
            .load_channel(&channel_id)
            .expect("load visual channel")
            .expect("visual channel persisted");
        assert_eq!(stored.enabled_participants_in_order().len(), 2);
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle channel-edit layout");
        seed_chat_providers(&shared);
        seed_healthy_chat_runtime(&shared);
        {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_secs() as i64;
            let mut chat = shared.chat_mut();
            let session_id = channel_id.to_string();
            chat.sessions = vec![SessionRef {
                id: session_id.clone(),
                title: "Release triage".to_string(),
                kind: ConversationKind::Channel,
                updated_unix: now - 2 * 60 * 60,
                participant_count: 2,
                participant_names: vec!["main-agent".to_string(), "coding-agent".to_string()],
            }];
            chat.session_id = session_id;
            chat.models_loading = false;
        }
        refresh_visual_layout(&window);
        window
            .get_by_role(SemanticsRole::Button)
            .with_name("Edit Release triage")
            .click()
            .expect("open channel edit dialog");
        app.run_until_idle().expect("settle channel edit dialog");
        let snapshot = window.snapshot().expect("channel edit snapshot");
        let button_names = snapshot
            .accessibility
            .nodes
            .iter()
            .filter(|node| node.role == SemanticsRole::Button)
            .filter_map(|node| node.name.as_deref())
            .collect::<Vec<_>>()
            .join(", ");
        for label in ["Remove main-agent", "Remove coding-agent"] {
            assert!(
                snapshot.accessibility.nodes.iter().any(|node| {
                    node.role == SemanticsRole::Button && node.name.as_deref() == Some(label)
                }),
                "{label} control should be visible in the channel edit dialog; buttons: {button_names}"
            );
        }
        capture("chat-composed-channel-edit-dialog", &window);
    }
}

/// Transcript layout captures: a channel whose replies name their speakers, with a notice and an
/// error between turns, at the wide row layout and at a pane narrow enough for bubbles.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_transcript_layout() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::ChatMessage;
    use sui::{Event, Size, WindowEvent};

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    for (mode, width, name) in [
        (AppThemeMode::Dark, 1280.0, "chat-transcript-channel-dark"),
        (AppThemeMode::Light, 1280.0, "chat-transcript-channel-light"),
        (AppThemeMode::Dark, 900.0, "chat-transcript-channel-narrow"),
    ] {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, name);
        shared.borrow_mut().theme_mode = mode;
        {
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            let mut chat = shared.chat_mut();
            chat.messages = vec![
                ChatMessage::user("Is the release ready to publish?"),
                ChatMessage::model(
                    "main-agent: The changelog and the upgrade notes are complete. I asked \
                     coding-agent to confirm the build before we tag it.",
                )
                .with_speaker("main-agent")
                .with_created_unix(now - 6 * 60),
                ChatMessage::model("main-agent: The docs link check also passes.")
                    .with_speaker("main-agent")
                    .with_created_unix(now - 5 * 60),
                ChatMessage::model(
                    "coding-agent: CI is green on all three targets and the installer smoke \
                     test passed.",
                )
                .with_speaker("coding-agent")
                .with_created_unix(now - 4 * 60),
                ChatMessage::system_info("coding-agent left the channel"),
                ChatMessage::user(
                    "Good. Tag it, publish the notes, and tell me if anything in the rollout \
                     needs attention while the first nodes upgrade tonight.",
                ),
                ChatMessage::system_error("Error: provider unavailable"),
            ];
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        window
            .dispatch_event_now(Event::Window(WindowEvent::Resized(Size::new(width, 720.0))))
            .expect("size transcript layout window");
        app.run_until_idle().expect("settle transcript layout");

        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!("wrote {}", path.display());
    }
}

/// Message captures: a reply written in Markdown with its actions under it, and the bar an
/// earlier question shows beside its bubble while the pointer is over it.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_message_actions() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::ChatMessage;
    use sui::SemanticsRole;

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");
    let question = "How should I roll the new placement policy out?";

    for (mode, hover, name) in [
        (AppThemeMode::Dark, false, "chat-message-actions-dark"),
        (AppThemeMode::Light, false, "chat-message-actions-light"),
        (AppThemeMode::Dark, true, "chat-message-actions-hover"),
    ] {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, name);
        shared.borrow_mut().theme_mode = mode;
        {
            let mut chat = shared.chat_mut();
            chat.info.agent = "main-agent".to_string();
            chat.messages = vec![
                ChatMessage::user(question),
                ChatMessage::model(
                    "# Rollout plan\n\nStage the policy on one rack before the fleet takes it.\n\n\
                     ## Before you start\n\n\
                     - Confirm every node reports the same manifest generation, including the \
                     ones that rejoined after last week's maintenance window.\n\
                     - Pause rebalancing.\n\n\
                     ### Apply\n\n\
                     ```bash\nsinomo cluster policy apply --stage rack-a\nsinomo cluster policy status\n```\n\n\
                     Watch the status until the stage reports **settled**.",
                ),
            ];
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle message actions");
        if hover {
            window
                .get_by_role(SemanticsRole::ListItem)
                .with_name(format!("You: {question}"))
                .hover()
                .expect("hover the question");
            app.run_until_idle().expect("settle hovered row");
        }

        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!("wrote {}", path.display());
    }
}

/// Running-turn captures: the activity row at the tail of a reply, a trace summary row with a
/// call in flight, and the banner for a problem the turn reports. The activity pulse must move
/// between two frames one step apart.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_turn_progress() {
    use sinomo_app::ui::chat::{ChatMessage, ChatToolActivity, ChatWorkTrace, ChatWorkTraceEntry};

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");
    let call = |tool: &str, input: serde_json::Value, status: &str| ChatToolActivity {
        step_index: 0,
        call_id: Some(format!("progress-{tool}")),
        tool: tool.to_string(),
        input: input.to_string(),
        status: status.to_string(),
        ..ChatToolActivity::default()
    };

    for (name, reply, notice) in [
        ("chat-turn-progress-thinking", "", "thinking…"),
        (
            "chat-turn-progress-tools",
            "I am checking the manifests before I change anything.",
            "tool call requested",
        ),
        (
            "chat-turn-progress-problem",
            "I am checking the manifests before I change anything.",
            "session save failed: DFS services shard replay delayed",
        ),
    ] {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, name);
        {
            let mut chat = shared.chat_mut();
            chat.info.agent = "main-agent".to_string();
            chat.messages = vec![
                ChatMessage::user("Audit the workspace manifests."),
                ChatMessage::model(reply),
            ];
            if !reply.is_empty() {
                chat.messages[1].work_trace = Some(ChatWorkTrace::from_entries(
                    [
                        call(
                            "read_file",
                            serde_json::json!({ "path": "Cargo.toml" }),
                            "completed",
                        ),
                        ChatToolActivity {
                            process_command: Some("cargo metadata --format-version 1".to_string()),
                            elapsed_ms: Some(3_200),
                            ..call(
                                "exec_command",
                                serde_json::json!({ "cmd": "cargo metadata" }),
                                "running",
                            )
                        },
                    ]
                    .into_iter()
                    .map(ChatWorkTraceEntry::Tool)
                    .collect(),
                ));
            }
            chat.streaming = true;
            chat.notice = Some(notice.to_string());
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle turn progress layout");

        let first = window.capture_screenshot().expect("capture screenshot");
        window.advance_time(0.45).expect("advance one pulse step");
        window.run_until_idle().expect("settle pulse step");
        let second = window.capture_screenshot().expect("capture screenshot");
        assert!(
            pixel_diff(&first, &second) > 0,
            "{name}: the activity pulse should move while the turn runs"
        );
        let path = dir.join(format!("sinomo-app-{name}.png"));
        second.write_png(&path).expect("write png");
        println!("wrote {}", path.display());
    }
}

/// Deterministic capture for the runtime telemetry chrome: the context budget bar, model usage,
/// active background-task counts, and the right-side activity rail.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_runtime_activity() {
    use sinomo_app::backend::chat_engine::RuntimeInfo;
    use sinomo_app::backend::chat_engine::{
        ChatContextLane, ChatContextSnapshot, ChatTaskSnapshot, ChatUsageSnapshot,
    };
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::{
        ActivityTone, ChatActivityEntry, ChatMessage, ChatToolActivity, ChatWorkTrace,
        ChatWorkTraceEntry,
    };

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    let seed_runtime = |shared: &sinomo_app::state::Shared| {
        let mut chat = shared.chat_mut();
        chat.info = RuntimeInfo {
            agent: "main-agent".to_string(),
            provider: "codex".to_string(),
            model: "gpt-5.5-codex".to_string(),
            account: Some("default".to_string()),
            effort: Some("medium".to_string()),
        };
        chat.messages = vec![
            ChatMessage::user(
                "Audit the daemon startup path and keep running cluster checks in the background.",
            ),
            ChatMessage::model(
                "I am assembling context, checking the recent daemon events, and starting the \
                       focused verification commands now.",
            ),
        ];
        chat.streaming = true;
        chat.notice = Some("session save failed: DFS services shard replay delayed".to_string());
        chat.context = Some(ChatContextSnapshot {
            step_index: 4,
            provider: "codex".to_string(),
            model: "gpt-5.5-codex".to_string(),
            total_bytes: 62_400,
            max_context_bytes: Some(196_608),
            compaction_threshold_bytes: Some(147_456),
            lanes: vec![
                ChatContextLane {
                    kind: "fixed_prompt".to_string(),
                    label: "agent package".to_string(),
                    bytes: 18_200,
                    priority: 100,
                },
                ChatContextLane {
                    kind: "recent_tail".to_string(),
                    label: "recent turn tail".to_string(),
                    bytes: 21_700,
                    priority: 80,
                },
                ChatContextLane {
                    kind: "retrieved_memories".to_string(),
                    label: "retrieved memory".to_string(),
                    bytes: 8_400,
                    priority: 60,
                },
                ChatContextLane {
                    kind: "current_work".to_string(),
                    label: "repo evidence".to_string(),
                    bytes: 14_100,
                    priority: 90,
                },
            ],
            included_count: 17,
            omitted_count: 3,
        });
        chat.usage = Some(ChatUsageSnapshot {
            provider: "codex".to_string(),
            model: "gpt-5.5-codex".to_string(),
            input_tokens: Some(14_204),
            output_tokens: Some(1_168),
        });
        chat.control.active_turn = true;
        chat.control.task_count = 2;
        chat.control.terminal_result_count = 1;
        chat.control.steering_count = 1;
        chat.control.follow_up_count = 1;
        chat.control.runtime_attached = true;
        chat.control.tasks = vec![
            ChatTaskSnapshot {
                task_id: "task-daemon-check".to_string(),
                kind: "verification".to_string(),
                summary: "daemon route audit".to_string(),
                status: "running".to_string(),
                progress_summary: Some("cargo test still streaming".to_string()),
                result_ref: None,
                active_op_id: Some("op-daemon-check".to_string()),
            },
            ChatTaskSnapshot {
                task_id: "task-cluster-gates".to_string(),
                kind: "cluster-check".to_string(),
                summary: "cluster readiness gates".to_string(),
                status: "pending".to_string(),
                progress_summary: Some("queued after daemon audit".to_string()),
                result_ref: None,
                active_op_id: None,
            },
        ];
        chat.messages[1].work_trace = Some(ChatWorkTrace::from_entries(
            [
                ChatToolActivity {
                    credential_request: None,
                    tool_call_id: None,
                    step_index: 4,
                    call_index: Some(0),
                    call_id: Some("call_exec_daemon".to_string()),
                    tool: "exec_command".to_string(),
                    input: "cargo test -p sinomo-daemon service_adapter".to_string(),
                    input_preview: "cargo test -p sinomo-daemon service_adapter".to_string(),
                    status: "completed".to_string(),
                    process_command: Some(
                        "cargo test -p sinomo-daemon service_adapter".to_string(),
                    ),
                    process_status: Some("completed".to_string()),
                    exit_code: Some(0),
                    elapsed_ms: Some(1842),
                    stdout: "test result: ok".to_string(),
                    stderr: String::new(),
                    output_files: Vec::new(),
                },
                ChatToolActivity {
                    credential_request: None,
                    tool_call_id: None,
                    step_index: 5,
                    call_index: Some(0),
                    call_id: Some("call_cluster_gate".to_string()),
                    tool: "sinomo test run".to_string(),
                    input: "--tag agent-readiness --require-cluster".to_string(),
                    input_preview: "--tag agent-readiness --require-cluster".to_string(),
                    status: "running".to_string(),
                    process_command: None,
                    process_status: None,
                    exit_code: None,
                    elapsed_ms: None,
                    stdout: String::new(),
                    stderr: String::new(),
                    output_files: Vec::new(),
                },
            ]
            .into_iter()
            .map(ChatWorkTraceEntry::Tool)
            .collect(),
        ));
        chat.activity = vec![
            ChatActivityEntry {
                title: "context assembled".to_string(),
                detail: "61.0 KiB across 17 model-visible sources".to_string(),
                tone: ActivityTone::Good,
            },
            ChatActivityEntry {
                title: "tool started: exec_command".to_string(),
                detail: "cargo test -p sinomo-daemon service_adapter".to_string(),
                tone: ActivityTone::Running,
            },
            ChatActivityEntry {
                title: "process completed".to_string(),
                detail: "exit 0 in 1842ms, stdout tail preserved".to_string(),
                tone: ActivityTone::Good,
            },
            ChatActivityEntry {
                title: "session save".to_string(),
                detail: "DFS services shard replay delayed".to_string(),
                tone: ActivityTone::Warn,
            },
            ChatActivityEntry {
                title: "model usage".to_string(),
                detail: "14204 input tokens, 1168 output tokens".to_string(),
                tone: ActivityTone::Neutral,
            },
        ];
        chat.stick_bottom = true;
        chat.scroll = f32::MAX;
    };

    for (mode, suffix) in [(AppThemeMode::Dark, "dark"), (AppThemeMode::Light, "light")] {
        let shared = boot(Tab::Sinomo);
        shared.borrow_mut().theme_mode = mode;
        seed_runtime(&shared);
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle()
            .expect("settle chat-runtime-activity layout");
        capture(&format!("chat-runtime-activity-{suffix}"), &window);
    }
}

/// FINAL polish captures (C3 icons + C4 elevation): a clean, clearly-named set so a reviewer can
/// see the finished state of every tab in BOTH themes. Names follow `sinomo-app-final-<area>-<dark|
/// light>.png` and land in `target/shots`.
///
/// Coverage:
/// * Sinomo/chat — a seeded transcript (real message bubbles, now with a subtle drop shadow) +
///   the empty state (real Lucide Sparkles mark) in dark + light.
/// * Files — the root listing + empty inspector, and a selected entry (the inspector node badge now
///   uses a real Lucide HardDrive icon) in dark + light.
/// * Settings — the Providers section and the Advanced section in dark + light.
/// * Chat selector OPEN — the provider `Select` dropdown menu, so the overlay shadow (B3) is visible
///   in the final shot, in dark + light.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_final_polish() {
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::ChatMessage;
    use sinomo_app::ui::settings::SettingsSection;

    let dir = target_shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("sinomo-app-final-{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    // Each capture runs from a fresh boot so the captures are independent. A small helper renders a
    // shared state (optionally light) to idle and snapshots it under `name`.
    let render = |name: &str, shared: sinomo_app::state::Shared| {
        let runtime = build_runtime(shared).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle layout");
        capture(name, &window);
    };

    // A sample transcript so the chat captures show real bubbles (with the new subtle elevation).
    let seed_conversation = |shared: &sinomo_app::state::Shared| {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("What is SIFS and how does replication work across cluster nodes?"),
            ChatMessage::model(
                "SIFS is Sinomo's distributed filesystem. Objects are content-addressed and \
                       placed on nodes by a placement policy; when you join a cluster, replicas are \
                       spread across members so a single node failure never loses data.",
            ),
            ChatMessage::user("Can I tune the replication factor?"),
            ChatMessage::model(
                "Yes — the replication factor is part of the placement policy and can be set \
                       per-path once the node is clustered.",
            ),
        ];
        chat.stick_bottom = true;
        chat.scroll = f32::MAX;
    };

    for (mode, suffix) in [(AppThemeMode::Dark, "dark"), (AppThemeMode::Light, "light")] {
        // -- Sinomo / chat: seeded transcript. --
        {
            let shared = boot(Tab::Sinomo);
            shared.borrow_mut().theme_mode = mode;
            seed_conversation(&shared);
            seed_chat_providers(&shared);
            seed_healthy_chat_runtime(&shared);
            render(&format!("sinomo-{suffix}"), shared);
        }

        // -- Sinomo / chat: empty state (real Lucide Sparkles mark). --
        {
            let shared = boot(Tab::Sinomo);
            shared.borrow_mut().theme_mode = mode;
            render(&format!("sinomo-empty-{suffix}"), shared);
        }

        // -- Files: root listing + empty inspector. --
        {
            let shared = boot(Tab::Files);
            shared.borrow_mut().theme_mode = mode;
            render(&format!("files-{suffix}"), shared);
        }

        // -- Files: a selected entry so the inspector populates (HardDrive node badge). --
        {
            let shared = boot(Tab::Files);
            shared.borrow_mut().theme_mode = mode;
            if !shared.files().entries.is_empty() {
                shared.files_mut().selected = Some(0);
            }
            render(&format!("files-selected-{suffix}"), shared);
        }

        // -- Settings: Providers section. --
        {
            let shared = boot(Tab::Settings);
            shared.borrow_mut().theme_mode = mode;
            shared.settings_mut().selected = Some(SettingsSection::Providers);
            render(&format!("settings-providers-{suffix}"), shared);
        }

        // -- Settings: Advanced (generic config editor). --
        {
            let shared = boot(Tab::Settings);
            shared.borrow_mut().theme_mode = mode;
            shared.settings_mut().selected = Some(SettingsSection::Configuration);
            render(&format!("settings-advanced-{suffix}"), shared);
        }

        // -- Chat provider Select OPEN: the dropdown overlay should cast a shadow (B3). --
        {
            let shared = boot(Tab::Sinomo);
            shared.borrow_mut().theme_mode = mode;
            seed_conversation(&shared);
            seed_chat_providers(&shared);
            seed_healthy_chat_runtime(&shared);
            let runtime = build_runtime(shared).expect("build runtime");
            let app = TestApp::from_runtime(runtime).expect("headless test app");
            let window = app.main_window().expect("main window");
            app.run_until_idle().expect("settle selector layout");
            // Open the provider Select chip through semantics so the dropdown screenshot is real.
            open_chat_provider_select(&window);
            capture(&format!("chat-dropdown-{suffix}"), &window);
        }
    }
}

/// `target/shots` under the crate (sibling to `target/debug`), so captures are easy to locate.
fn target_shots_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("target")
        .join("shots")
}

/// Count pixels that differ between two same-sized RGBA screenshots.
fn pixel_diff(a: &sui_testing::Screenshot, b: &sui_testing::Screenshot) -> usize {
    let (pa, pb) = (a.pixels(), b.pixels());
    if pa.len() != pb.len() {
        return pa.len().max(pb.len());
    }
    pa.chunks_exact(4)
        .zip(pb.chunks_exact(4))
        .filter(|(x, y)| x != y)
        .count()
}

fn assert_provider_dropdown_visible(
    before: &sui_testing::Screenshot,
    after: &sui_testing::Screenshot,
    select_bounds: sui::Rect,
    option_count: usize,
) {
    let row_height = select_bounds.height().max(1.0);
    let menu_height = row_height * option_count as f32;
    let below = sui::Rect::new(
        select_bounds.x(),
        select_bounds.max_y() + 6.0,
        select_bounds.width(),
        menu_height,
    );
    let above = sui::Rect::new(
        select_bounds.x(),
        select_bounds.y() - 6.0 - menu_height,
        select_bounds.width(),
        menu_height,
    );
    let changed_pixels =
        pixel_diff_in_rect(before, after, below).max(pixel_diff_in_rect(before, after, above));

    assert!(
        changed_pixels > 400,
        "expanded provider Select should visibly paint its menu outside the chip; \
         changed_pixels={changed_pixels}, select_bounds={select_bounds:?}"
    );
}

fn pixel_diff_in_rect(
    a: &sui_testing::Screenshot,
    b: &sui_testing::Screenshot,
    rect: sui::Rect,
) -> usize {
    if a.width() != b.width() || a.height() != b.height() {
        return a
            .pixels()
            .len()
            .max(b.pixels().len())
            .checked_div(4)
            .unwrap_or(0);
    }

    let left = rect.x().floor().max(0.0) as u32;
    let top = rect.y().floor().max(0.0) as u32;
    let right = rect.max_x().ceil().max(0.0) as u32;
    let bottom = rect.max_y().ceil().max(0.0) as u32;
    let right = right.min(a.width());
    let bottom = bottom.min(a.height());
    if left >= right || top >= bottom {
        return 0;
    }

    let mut changed = 0usize;
    let a_pixels = a.pixels();
    let b_pixels = b.pixels();
    for y in top..bottom {
        for x in left..right {
            let offset = ((y * a.width() + x) * 4) as usize;
            if a_pixels[offset..offset + 4] != b_pixels[offset..offset + 4] {
                changed += 1;
            }
        }
    }
    changed
}

/// Issue 1 (Enter-to-send): a plain Enter dispatched to the focused composer must start a turn
/// (the `TextArea::on_submit` -> `ChatState::submit` wiring), not merely insert a newline.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn enter_in_composer_sends_the_message() {
    use sui::{Event, KeyState, KeyboardEvent, SemanticsRole};

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    // Focus the composer input through semantics (stable as the layout evolves).
    window
        .get_by_role(SemanticsRole::TextInput)
        .with_name("chat-input")
        .click()
        .expect("focus composer input");

    // Type a short message.
    for key in ["H", "i"] {
        root.dispatch_event(Event::Keyboard(KeyboardEvent::new(key, KeyState::Pressed)))
            .expect("key");
    }
    app.run_until_idle().expect("settle typing");
    assert_eq!(
        shared.chat().input,
        "Hi",
        "the draft captured the keystrokes"
    );
    assert!(!shared.chat().streaming, "no turn until Enter is pressed");

    // A plain Enter (no Shift) submits.
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("enter");

    // `submit()` synchronously pushes the user message and clears the draft (deterministic, before
    // the worker thread does anything). The streaming flag is set true synchronously too; the worker
    // may or may not have flipped it back by now, so the load-bearing assertion is that the message
    // was sent — not merely that a newline was inserted.
    assert_eq!(
        shared.chat().messages.first().map(|m| m.text.clone()),
        Some("Hi".to_string()),
        "plain Enter sends the typed draft as a user message (Enter-to-send)"
    );
    assert!(
        shared.chat().input.is_empty(),
        "the draft is cleared after Enter sends it (not a newline inserted)"
    );
}

/// Issue 1 (Shift+Enter): Shift+Enter must NOT send — it inserts a newline into the draft.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn shift_enter_in_composer_inserts_a_newline() {
    use sui::{Event, KeyState, KeyboardEvent, SemanticsRole};

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    window
        .get_by_role(SemanticsRole::TextInput)
        .with_name("chat-input")
        .click()
        .expect("focus composer input");

    for key in ["a", "b"] {
        root.dispatch_event(Event::Keyboard(KeyboardEvent::new(key, KeyState::Pressed)))
            .expect("key");
    }
    // Shift+Enter: a newline, not a submit.
    let mut shift_enter = KeyboardEvent::new("Enter", KeyState::Pressed);
    shift_enter.modifiers.shift = true;
    root.dispatch_event(Event::Keyboard(shift_enter))
        .expect("shift+enter");
    app.run_until_idle().expect("settle");

    assert!(!shared.chat().streaming, "Shift+Enter must not send");
    assert!(
        shared.chat().input.contains('\n'),
        "Shift+Enter inserts a newline into the draft (draft = {:?})",
        shared.chat().input
    );
}

/// When no provider is configured, the composer should read as setup-required rather than accepting
/// a draft that cannot be sent. Connection recovery may be visible at the same time, so the selector
/// still exposes provider setup as a separate prerequisite.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn composer_without_provider_is_read_only_and_opens_setup() {
    use sui::{Event, KeyState, KeyboardEvent, SemanticsRole};

    let shared = boot(Tab::Sinomo);
    {
        let mut chat = shared.chat_mut();
        chat.providers.clear();
        chat.models_loading = false;
        chat.notice =
            Some("chat list failed: chat persistence requires a daemon connection".to_string());
    }

    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    window
        .get_by_role(SemanticsRole::TextInput)
        .with_name("chat-input")
        .click()
        .expect("focus composer input");

    for key in ["H", "i"] {
        root.dispatch_event(Event::Keyboard(KeyboardEvent::new(key, KeyState::Pressed)))
            .expect("key");
    }
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("enter");
    app.run_until_idle().expect("settle typing attempt");

    assert!(
        shared.chat().input.is_empty(),
        "no-provider composer must not accept a draft"
    );
    assert!(
        shared.chat().messages.is_empty(),
        "Enter on the no-provider composer must not send a turn"
    );
    assert!(
        !shared.chat().streaming,
        "Enter on the no-provider composer must not start streaming"
    );

    window
        .get_by_role(SemanticsRole::Button)
        .with_name("Provider setup")
        .click()
        .expect("click Provider setup");

    assert_eq!(shared.borrow().active_tab, Tab::Settings);
    let settings = shared.settings();
    assert_eq!(
        settings.selected,
        Some(sinomo_app::ui::settings::SettingsSection::Providers)
    );
    assert!(settings.provider_add_open);
}

/// Issue 3 (relayout outside a pointer gesture): when `streaming` flips while the request-animation
/// -frame pump is alive — as a `TurnDone` worker event does, with no pointer gesture — the composer
/// must relayout (Spinner -> Send), not just sit stale. Drive the pump with animation frames and
/// assert the composer pixels change across the streaming on/off transition.
#[test]
#[ignore = "SUI visual smoke; run explicitly with --ignored --nocapture"]
fn pump_relayouts_composer_when_streaming_flips() {
    use sinomo_app::ui::chat::ChatMessage;
    use sui::{Event, Point, PointerEvent, PointerEventKind};

    let shared = boot(Tab::Sinomo);
    {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("Hello?"),
            ChatMessage::model("Working on it"),
        ];
        chat.streaming = true;
        chat.notice = Some("thinking…".to_string());
        chat.stick_bottom = true;
        chat.scroll = f32::MAX;
    }
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle streaming layout");

    // The composer shows a Spinner while streaming.
    let streaming_shot = window.capture_screenshot().expect("capture streaming");

    // Flip streaming off the way a `TurnDone` worker event would — with NO pointer gesture on the
    // composer/sidebar. Then nudge the pump alive with a bare pointer move over the transcript (not
    // a click, so no selection changes and no `RebuildOnChange` rebuilds from the gesture itself);
    // the pump's next tick must notice the signature change and force a full relayout that rebuilds
    // the composer (Spinner -> Send). The move's dispatch runs the harness to idle, delivering that
    // pump frame.
    shared.chat_mut().streaming = false;
    root.dispatch_event(Event::Pointer(PointerEvent::new(
        PointerEventKind::Move,
        Point::new(600.0, 300.0),
    )))
    .expect("move");
    app.run_until_idle().expect("settle pump-driven relayout");

    let settled_shot = window.capture_screenshot().expect("capture settled");

    assert!(
        !shared.chat().streaming,
        "streaming was flipped off (TurnDone-style)"
    );
    let diff = pixel_diff(&streaming_shot, &settled_shot);
    assert!(
        diff > 0,
        "the pump must relayout the composer (Spinner -> Send) when streaming flips outside a \
         pointer gesture; got {diff} changed pixels"
    );
}

fn command_key(root: &sui_testing::Locator, key: &str) {
    use sui::{Event, KeyState, KeyboardEvent};
    let mut event = KeyboardEvent::new(key, KeyState::Pressed);
    event.modifiers.control = true;
    root.dispatch_event(Event::Keyboard(event)).expect("key");
}

fn right_click_at(root: &sui_testing::Locator, x: f32, y: f32) {
    use sui::{Event, Point, PointerButton, PointerButtons, PointerEvent, PointerEventKind};
    let pos = Point::new(x, y);
    root.dispatch_event(Event::Pointer(PointerEvent::new(
        PointerEventKind::Move,
        pos,
    )))
    .expect("move");
    let mut down = PointerEvent::new(PointerEventKind::Down, pos);
    down.pointer_id = 1;
    down.button = Some(PointerButton::Secondary);
    down.buttons = PointerButtons::new(2);
    root.dispatch_event(Event::Pointer(down)).expect("down");
    let mut up = PointerEvent::new(PointerEventKind::Up, pos);
    up.pointer_id = 1;
    up.button = Some(PointerButton::Secondary);
    root.dispatch_event(Event::Pointer(up)).expect("up");
}

/// Composer clipboard flow: select-all + copy puts the draft on the runtime
/// clipboard; paste replaces the selection from it.
#[test]
#[ignore = "SUI interaction smoke; run explicitly with --ignored --nocapture"]
fn composer_copy_paste_round_trip_through_runtime_clipboard() {
    use sui::{Event, KeyState, KeyboardEvent, SemanticsRole};

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let clipboard = runtime.clipboard();
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    window
        .get_by_role(SemanticsRole::TextInput)
        .with_name("chat-input")
        .click()
        .expect("focus composer input");
    for key in ["H", "e", "l", "l", "o"] {
        root.dispatch_event(Event::Keyboard(KeyboardEvent::new(key, KeyState::Pressed)))
            .expect("key");
    }
    app.run_until_idle().expect("settle typed draft");
    assert_eq!(shared.chat().input, "Hello");

    command_key(&root, "a");
    command_key(&root, "c");
    assert_eq!(
        clipboard.text().as_deref(),
        Some("Hello"),
        "Ctrl+C must copy the composer selection to the runtime clipboard"
    );

    clipboard.set_text("pasted text");
    command_key(&root, "a");
    command_key(&root, "v");
    app.run_until_idle().expect("settle pasted draft");
    assert_eq!(
        shared.chat().input,
        "pasted text",
        "Ctrl+V must replace the selection with the clipboard text"
    );

    command_key(&root, "a");
    command_key(&root, "x");
    app.run_until_idle().expect("settle cut draft");
    assert_eq!(
        clipboard.text().as_deref(),
        Some("pasted text"),
        "Ctrl+X must copy the selection before deleting it"
    );
    assert_eq!(
        shared.chat().input,
        "",
        "Ctrl+X must delete the selected draft"
    );

    // Menu-driven paste: right-click the (empty) composer, where Paste is the
    // first enabled item, and activate it with Enter.
    clipboard.set_text("pasted from menu");
    right_click_at(&root, 700.0, 626.0);
    app.run_until_idle().expect("settle composer menu");
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("activate Paste");
    app.run_until_idle().expect("settle menu paste");
    assert_eq!(
        shared.chat().input,
        "pasted from menu",
        "the context menu Paste must insert the clipboard text into the draft"
    );
}

/// Transcript context-menu flow: right-click opens the menu over a bubble,
/// Select All selects every transcript line, and Copy puts the joined
/// message text on the runtime clipboard.
#[test]
#[ignore = "SUI interaction smoke; run explicitly with --ignored --nocapture"]
fn transcript_context_menu_select_all_then_copy() {
    use sinomo_app::ui::chat::ChatMessage;
    use sui::{Event, KeyState, KeyboardEvent};

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("alpha question"),
            ChatMessage::model("beta answer"),
        ];
    }
    let runtime = build_runtime(shared.clone()).expect("build runtime");
    let clipboard = runtime.clipboard();
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    // Right-click over the transcript (the first bubble paints near the top
    // of the work area, right of the 250px sidebar in the 1280x720 window).
    right_click_at(&root, 400.0, 60.0);
    app.run_until_idle().expect("settle opened menu");

    // No selection yet: "Copy" is disabled, so the menu highlights
    // "Copy Message" first; one step down reaches "Select All".
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "ArrowDown",
        KeyState::Pressed,
    )))
    .expect("arrow down");
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("activate Select All");
    app.run_until_idle().expect("settle selection");

    // With a live selection "Copy" is the first enabled item.
    right_click_at(&root, 400.0, 60.0);
    app.run_until_idle().expect("settle reopened menu");
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("activate Copy");

    let copied = clipboard.text().unwrap_or_default();
    assert!(
        copied.contains("alpha question") && copied.contains("beta answer"),
        "Select All + Copy must place both transcript messages on the clipboard, got {copied:?}"
    );
    assert!(
        copied.contains("\n\n"),
        "messages should be separated by a blank line, got {copied:?}"
    );
}

/// Transcript selection + context menu, for visual inspection: seeds a short
/// conversation, selects every line, then re-opens the right-click menu.
#[test]
#[ignore = "dev screenshot capture; run explicitly with --ignored --nocapture"]
fn capture_chat_selection_menu() {
    use sinomo_app::ui::chat::ChatMessage;
    use sui::{Event, KeyState, KeyboardEvent};

    let dir = shots_dir();
    std::fs::create_dir_all(&dir).expect("create shots dir");

    let shared = boot(Tab::Sinomo);
    seed_chat_providers(&shared);
    {
        let mut chat = shared.chat_mut();
        chat.messages = vec![
            ChatMessage::user("How do I share a folder over SIFS?"),
            ChatMessage::model(
                "Mount the namespace first, then publish the folder:\n\n```sh\nsinomo sifs mount ~/mesh\nsinomo sifs share ~/mesh/docs\n```\n\nThe share stays writable while the node is online.",
            ),
        ];
    }
    let runtime = build_runtime(shared).expect("build runtime");
    let app = TestApp::from_runtime(runtime).expect("headless test app");
    let window = app.main_window().expect("main window");
    let root = window.root();
    app.run_until_idle().expect("settle initial layout");

    // Select the whole transcript through the right-click menu, then capture
    // the line highlights.
    right_click_at(&root, 400.0, 60.0);
    app.run_until_idle().expect("settle opened menu");
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "ArrowDown",
        KeyState::Pressed,
    )))
    .expect("arrow down");
    root.dispatch_event(Event::Keyboard(KeyboardEvent::new(
        "Enter",
        KeyState::Pressed,
    )))
    .expect("activate Select All");
    app.run_until_idle().expect("settle selection");
    let shot = window.capture_screenshot().expect("capture selection");
    let path = dir.join("sinomo-app-chat-selection.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());

    // Re-open the menu over the selection for the menu capture; advance time
    // so the entrance animation completes before the shot.
    right_click_at(&root, 400.0, 60.0);
    app.run_until_idle().expect("settle reopened menu");
    app.advance_time(0.4).expect("advance menu entrance");
    app.run_until_idle().expect("settle menu entrance");
    let shot = window.capture_screenshot().expect("capture menu");
    let path = dir.join("sinomo-app-chat-selection-menu.png");
    shot.write_png(&path).expect("write png");
    println!("wrote {}", path.display());
}

/// Where the README's screenshots live. `SINOMO_APP_SHOTS` redirects them for a trial run.
fn readme_shots_dir() -> std::path::PathBuf {
    std::env::var("SINOMO_APP_SHOTS")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("..")
                .join("..")
                .join("docs")
                .join("assets")
                .join("readme")
        })
}

/// Let the conversation catalog of a fresh data directory finish loading, so a capture shows
/// the settled sidebar rather than its loading row.
fn settle_conversation_history(
    shared: &sinomo_app::state::Shared,
    app: &TestApp,
    window: &sui_testing::TestWindow,
) {
    for _ in 0..240 {
        // No window event loop delivers the catalog worker's wake here.
        if shared.chat_mut().pump_session_list() {
            shared.publish_chat_signals();
            refresh_visual_layout(window);
        }
        let _ = app.run_until_idle();
        let loading = window
            .snapshot_now()
            .expect("snapshot conversation history")
            .accessibility
            .nodes
            .iter()
            .any(|node| {
                node.name
                    .as_deref()
                    .is_some_and(|name| name.to_ascii_lowercase().contains("loading"))
            });
        if !loading {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    panic!("conversation history did not finish loading");
}

/// A headless boot has no daemon, so the surfaces that need one report it. The README shows
/// the app as it looks connected, without those reports.
fn clear_daemonless_reports(shared: &sinomo_app::state::Shared) {
    {
        let mut chat = shared.chat_mut();
        chat.notice = None;
        chat.activity.clear();
    }
    shared.settings_mut().skill_action_error = None;
    shared.publish_chat_signals();
    shared.publish_settings_signals();
}

/// The screenshots the repository README shows: a chat with tool activity in dark and light,
/// a SIFS folder with placement badges, and a three-node cluster topology. Every state is seeded, so
/// the images do not depend on a model provider, a daemon or the operator's own files.
///
/// ```sh
/// cargo test -p sinomo-app --test visual -- --ignored --nocapture capture_readme_screenshots
/// ```
#[test]
#[ignore = "writes the README screenshots; run explicitly with --ignored --nocapture"]
fn capture_readme_screenshots() {
    use sinomo_app::backend::cluster::{
        ClusterEndpointInfo, ClusterLinkInfo, ClusterNodeInfo, ClusterSnapshot,
    };
    use sinomo_app::theme::AppThemeMode;
    use sinomo_app::ui::chat::{
        ChatMessage, ChatToolActivity, ChatWorkTrace, ChatWorkTraceEntry, ConversationKind,
        SessionRef,
    };
    use sinomo_client::{
        SifsEntry, SifsEntryMetadata, SifsEntryPlacement, SifsObjectDetails, SifsObjectHealth,
        SifsPinDetails,
    };

    let dir = readme_shots_dir();
    std::fs::create_dir_all(&dir).expect("create README shots dir");
    let capture = |name: &str, window: &sui_testing::TestWindow| {
        let shot = window.capture_screenshot().expect("capture screenshot");
        let path = dir.join(format!("{name}.png"));
        shot.write_png(&path).expect("write png");
        println!(
            "wrote {} ({}x{})",
            path.display(),
            shot.width(),
            shot.height()
        );
    };

    let read_file = |step_index: usize, path: &str| ChatToolActivity {
        credential_request: None,
        tool_call_id: None,
        step_index,
        call_index: Some(0),
        call_id: Some(format!("readme_read_file_{step_index}")),
        tool: "read_file".to_string(),
        input: serde_json::json!({ "path": path }).to_string(),
        input_preview: path.to_string(),
        status: "completed".to_string(),
        process_command: None,
        process_status: None,
        exit_code: None,
        elapsed_ms: Some(12),
        stdout: String::new(),
        stderr: String::new(),
        output_files: Vec::new(),
    };

    for (mode, name) in [
        (AppThemeMode::Dark, "app-chat-dark"),
        (AppThemeMode::Light, "app-chat-light"),
    ] {
        let (shared, _cleanup) = boot_with_visual_data_dir(Tab::Sinomo, name);
        shared.borrow_mut().theme_mode = mode;
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        settle_conversation_history(&shared, &app, &window);

        seed_chat_providers(&shared);
        seed_healthy_chat_runtime(&shared);
        {
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            let mut chat = shared.chat_mut();
            chat.sessions = vec![
                SessionRef {
                    id: "readme-release-notes".to_string(),
                    title: "Release notes review".to_string(),
                    kind: ConversationKind::Chat,
                    updated_unix: now - 4 * 60,
                    participant_count: 1,
                    participant_names: Vec::new(),
                },
                SessionRef {
                    id: "readme-release-triage".to_string(),
                    title: "Release triage".to_string(),
                    kind: ConversationKind::Channel,
                    updated_unix: now - 2 * 60 * 60,
                    participant_count: 2,
                    participant_names: vec!["main-agent".to_string(), "coding-agent".to_string()],
                },
                SessionRef {
                    id: "readme-backup-plan".to_string(),
                    title: "Home server backup plan".to_string(),
                    kind: ConversationKind::Chat,
                    updated_unix: now - 26 * 60 * 60,
                    participant_count: 1,
                    participant_names: Vec::new(),
                },
            ];
            chat.messages = vec![
                ChatMessage::user(
                    "Review the release notes draft and tell me what is missing before we publish.",
                ),
                ChatMessage::model(
                    "## Release notes review\n\nThe draft covers shared provider accounts and the \
                     Files redesign. Three things are still missing:\n\n- Upgrade steps for a \
                     cluster with more than one node\n- The placement policy that new folders \
                     start with\n- A link to the troubleshooting guide\n\nCheck the cluster \
                     before you publish:\n\n```sh\nsinomo cluster health\n```",
                ),
            ];
            chat.messages[1].work_trace = Some(ChatWorkTrace::from_entries(
                [
                    read_file(0, "/services/release-notes.md"),
                    read_file(1, "/services/logs/rollout.log"),
                ]
                .into_iter()
                .map(ChatWorkTraceEntry::Tool)
                .collect(),
            ));
            chat.session_id = "readme-release-notes".to_string();
            chat.stick_bottom = true;
            chat.scroll = f32::MAX;
        }
        clear_daemonless_reports(&shared);
        refresh_visual_layout(&window);
        capture(name, &window);
    }

    // Files: a SIFS folder whose rows carry placement badges, with one file selected.
    {
        let entry = |name: &str, is_dir: bool, size: Option<u64>| SifsEntry {
            name: name.to_string(),
            path: format!("/services/{name}"),
            is_dir,
            is_link: false,
            size,
        };
        let placement =
            |name: &str, locations: &[&str], desired_replicas: usize| SifsEntryMetadata {
                path: format!("/services/{name}"),
                object_id: format!("obj-{name}"),
                version: "version-42".to_string(),
                modified_at_unix_nanos: 1_766_000_030_000_000_000,
                policy: "replicated-eventual".to_string(),
                current_locations: locations.iter().map(|node| node.to_string()).collect(),
                placement: Some(SifsEntryPlacement {
                    agent_state: "current".to_string(),
                    desired_replicas,
                }),
            };
        let shared = boot(Tab::Files);
        {
            let mut files = shared.files_mut();
            files.loaded = true;
            files.loading = false;
            files.error = None;
            files.clustered = true;
            files.node_id = "workstation".to_string();
            files.path = "/services".to_string();
            files.entries = vec![
                entry("logs", true, None),
                entry("models", true, None),
                entry("artifact.bin", false, Some(4_194_304)),
                entry("meeting-recording.webm", false, Some(268_435_456)),
                entry("release-notes.md", false, Some(8_192)),
            ];
            files.entries_total_count = files.entries.len();
            files.seed_entry_metadata_for_capture(vec![
                placement("logs", &["workstation", "home-server"], 2),
                placement("models", &["home-server"], 1),
                placement("artifact.bin", &["workstation", "home-server"], 2),
                placement(
                    "meeting-recording.webm",
                    &["workstation", "home-server", "laptop"],
                    3,
                ),
                placement("release-notes.md", &["workstation", "home-server"], 2),
            ]);
            files.selected = Some(2);
            files.selected_details = Some(SifsObjectDetails {
                file_system_id: "sifs".to_string(),
                object_id: "obj-artifact.bin".to_string(),
                path: "/services/artifact.bin".to_string(),
                kind: "file".to_string(),
                version: "version-42".to_string(),
                content_hash: Some("sha256:8df4e83a7f2d0c1b".to_string()),
                size_bytes: Some(4_194_304),
                link_count: 1,
                mode: 0o644,
                uid: 1000,
                gid: 1000,
                accessed_at_unix_nanos: 1_766_000_000_000_000_000,
                modified_at_unix_nanos: 1_766_000_030_000_000_000,
                created_at_unix_nanos: 1_766_000_000_000_000_000,
                changed_at_unix_nanos: 1_766_000_030_000_000_000,
                policy: "replicated-eventual".to_string(),
                current_locations: vec!["workstation".to_string(), "home-server".to_string()],
                local_pins: vec![SifsPinDetails {
                    pinned_by_node_id: "workstation".to_string(),
                    mode: "content".to_string(),
                    created_at_unix_nanos: Some(1_766_000_040_000_000_000),
                }],
                metadata_shard: None,
                placement: None,
                health: Some(SifsObjectHealth {
                    agent_state: "healthy".to_string(),
                    version_count: 1,
                    receipt_count: 2,
                    intent_count: 0,

                    pending_repair_count: 0,
                    missing_replica_nodes: Vec::new(),
                }),
            });
            files.details_loading = false;
            files.details_error = None;
        }
        shared.publish_files_signals();
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle files layout");
        clear_daemonless_reports(&shared);
        refresh_visual_layout(&window);
        // The Locations panel lists the capturing machine's own drives and folders.
        window
            .get_by_role(sui::SemanticsRole::Button)
            .with_name("Close Locations")
            .click()
            .expect("close the Locations panel");
        app.run_until_idle()
            .expect("settle files without Locations");
        capture("app-files-dark", &window);
    }

    // Cluster: three members of one cluster, as the workstation sees them.
    {
        let node =
            |id: &str, name: &str, role: &str, platform: &str, address: &str| ClusterNodeInfo {
                node_id: id.to_string(),
                display_name: name.to_string(),
                process: "daemon-main".to_string(),
                node_role: role.to_string(),
                member_role: "voter".to_string(),
                member_state: "voter".to_string(),
                availability: "online".to_string(),
                daemon_version: env!("CARGO_PKG_VERSION").to_string(),
                commit: None,
                platform: Some(platform.to_string()),
                pid: None,
                address: Some(address.to_string()),
                bind_address: None,
                rollout: None,
                observed_at: "now".to_string(),
                public_reachable: false,
                endpoints: vec![ClusterEndpointInfo {
                    endpoint_id: format!("{id}-lan"),
                    transport: "lan-tcp".to_string(),
                    address: address.to_string(),
                    source: "cluster-connectivity".to_string(),
                    privacy: "lan".to_string(),
                    priority: 10,
                    latency_ms: Some(2),
                    public_ip: false,
                    reachable: true,
                }],
            };
        let link = |source: &str, target: &str, address: &str, latency_ms: u64| ClusterLinkInfo {
            source_node_id: source.to_string(),
            target_node_id: target.to_string(),
            endpoint_id: format!("{target}-lan"),
            transport: "lan-tcp".to_string(),
            address: address.to_string(),
            privacy: "lan".to_string(),
            state: "healthy".to_string(),
            latency_ms: Some(latency_ms),
            consecutive_failures: 0,
            public_ip: false,
        };
        let shared = boot(Tab::Cluster);
        shared.cluster_mut().snapshot = ClusterSnapshot {
            cluster_id: Some("home".to_string()),
            local_node_id: Some("node-workstation".to_string()),
            nodes: vec![
                node(
                    "node-workstation",
                    "workstation",
                    "workstation",
                    "windows/x86_64",
                    "10.0.0.4:21353",
                ),
                node(
                    "node-home-server",
                    "home-server",
                    "server",
                    "linux/x86_64",
                    "10.0.0.5:21353",
                ),
                node(
                    "node-laptop",
                    "laptop",
                    "workstation",
                    "linux/aarch64",
                    "10.0.0.6:21353",
                ),
            ],
            links: vec![
                link("node-workstation", "node-home-server", "10.0.0.5:21353", 2),
                link("node-workstation", "node-laptop", "10.0.0.6:21353", 4),
                link("node-home-server", "node-laptop", "10.0.0.6:21353", 3),
            ],
            source: "daemon connected".to_string(),
            observed_at: "now".to_string(),
            warnings: Vec::new(),
        };
        shared.publish_cluster_signals();
        let runtime = build_runtime(shared.clone()).expect("build runtime");
        let app = TestApp::from_runtime(runtime).expect("headless test app");
        let window = app.main_window().expect("main window");
        app.run_until_idle().expect("settle cluster layout");
        clear_daemonless_reports(&shared);
        refresh_visual_layout(&window);
        window
            .get_by_role(sui::SemanticsRole::Button)
            .with_name("Topology")
            .click()
            .expect("open the cluster topology");
        shared.cluster_mut().refreshing = false;
        shared.publish_cluster_signals();
        app.run_until_idle().expect("settle cluster topology");
        app.advance_time(0.5).expect("finish topology entrance");
        app.run_until_idle().expect("paint cluster topology");
        refresh_visual_layout(&window);
        // The graph alone, at the window's own aspect ratio so it pairs with the Files shot.
        let graph = window
            .capture_screenshot()
            .expect("capture cluster topology")
            .crop(sui::Rect::new(0.0, 80.0, 890.0, 500.0))
            .expect("crop the topology graph");
        let path = dir.join("app-cluster-dark.png");
        graph.write_png(&path).expect("write png");
        println!("wrote {}", path.display());
    }
}

fn fixture_vault_reference(name: &str) -> String {
    sinomo_runtime::api::vault::ItemRef {
        item: sinomo_runtime::core::Id::derived("vault-test-account", name.as_bytes()),
        owner_key: [5; 32],
    }
    .encode()
}
