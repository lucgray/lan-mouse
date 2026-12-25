use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};

use adw::subclass::prelude::*;
use adw::{ActionRow, PreferencesGroup, ToastOverlay, prelude::*};
use glib::subclass::InitializingObject;
use gtk::glib::clone;
use gtk::{
    Box, Button, CenterBox, CompositeTemplate, Image, Label, ListBox, ProgressBar, Revealer, gdk,
    gio, glib,
};

use crate::daemon_client::DaemonClient;
use lan_mouse_ipc::{DEFAULT_PORT, Position, WindowIdentifier};

use crate::authorization_window::AuthorizationWindow;
use crate::client_row::ClientRow;
use crate::settings_window::SettingsWindow;

#[derive(CompositeTemplate, Default)]
#[template(resource = "/io/github/lucgray/Mouskip/window.ui")]
pub struct Window {
    #[template_child]
    pub authorized_placeholder: TemplateChild<ActionRow>,
    #[template_child]
    pub fingerprint_row: TemplateChild<ActionRow>,
    #[template_child]
    pub client_list: TemplateChild<ListBox>,
    #[template_child]
    pub client_placeholder: TemplateChild<ActionRow>,
    #[template_child]
    pub topology_status: TemplateChild<Label>,
    #[template_child]
    pub topology_hostname_label: TemplateChild<Label>,
    #[template_child]
    pub topology_top_slot: TemplateChild<Box>,
    #[template_child]
    pub topology_left_slot: TemplateChild<Box>,
    #[template_child]
    pub topology_right_slot: TemplateChild<Box>,
    #[template_child]
    pub topology_bottom_slot: TemplateChild<Box>,
    #[template_child]
    pub hostname_copy_icon: TemplateChild<Image>,
    #[template_child]
    pub hostname_label: TemplateChild<Label>,
    #[template_child]
    pub toast_overlay: TemplateChild<ToastOverlay>,
    #[template_child]
    pub transfer_revealer: TemplateChild<Revealer>,
    #[template_child]
    pub auth_revealer: TemplateChild<Revealer>,
    #[template_child]
    pub auth_scrim: TemplateChild<CenterBox>,
    #[template_child]
    pub transfer_label: TemplateChild<Label>,
    #[template_child]
    pub transfer_bar: TemplateChild<ProgressBar>,
    pub file_transfers: RefCell<Option<crate::file_transfers::FileTransfers>>,
    pub local_fingerprint: RefCell<Option<String>>,
    #[template_child]
    pub capture_emulation_group: TemplateChild<PreferencesGroup>,
    #[template_child]
    pub capture_status_row: TemplateChild<ActionRow>,
    #[template_child]
    pub emulation_status_row: TemplateChild<ActionRow>,
    #[template_child]
    pub input_emulation_button: TemplateChild<Button>,
    #[template_child]
    pub input_capture_button: TemplateChild<Button>,
    #[template_child]
    pub authorized_list: TemplateChild<ListBox>,
    pub clients: RefCell<Option<gio::ListStore>>,
    pub authorized: RefCell<Option<gio::ListStore>>,
    pub(crate) daemon_client: RefCell<Option<DaemonClient>>,
    pub daemon_generation: Cell<u64>,
    pub daemon_ready: Cell<bool>,
    pub window_identifier: RefCell<Option<WindowIdentifier>>,
    #[template_child]
    pub connection_row: TemplateChild<ActionRow>,
    #[template_child]
    pub service_controls: TemplateChild<gtk::Box>,
    pub capture_active: Cell<bool>,
    pub emulation_active: Cell<bool>,
    pub authorization_window: RefCell<Option<AuthorizationWindow>>,
    pub fingerprint_window: RefCell<Option<crate::fingerprint_window::FingerprintWindow>>,
    pub(super) authorization_queue: RefCell<super::authorization::AuthorizationQueue>,
    pub authorization_next: RefCell<Option<glib::SourceId>>,
    pub settings_window: RefCell<Option<SettingsWindow>>,
    /// last settings state received from the daemon
    pub settings: RefCell<crate::settings_window::SettingsValues>,
    /// recently shown toast texts — a persistent failure should not
    /// pile up identical toasts faster than the user can dismiss them
    pub recent_toasts: RefCell<std::collections::HashMap<String, std::time::Instant>>,
    /// positions requested by clicking empty topology slots, applied to
    /// the next clients created by the daemon
    pub pending_positions: RefCell<VecDeque<Position>>,
    /// modal detail windows keyed by client handle; rows duplicate the
    /// hidden backing rows but bind to the same client objects
    pub client_details: RefCell<HashMap<lan_mouse_ipc::ClientHandle, (adw::Window, ClientRow)>>,
}

#[glib::object_subclass]
impl ObjectSubclass for Window {
    // `NAME` needs to match `class` attribute of template
    const NAME: &'static str = "LanMouseWindow";
    const ABSTRACT: bool = false;

    type Type = super::Window;
    type ParentType = adw::ApplicationWindow;

    fn class_init(klass: &mut Self::Class) {
        klass.bind_template();
        klass.bind_template_callbacks();
    }

    fn instance_init(obj: &InitializingObject<Self>) {
        obj.init_template();
    }
}

#[gtk::template_callbacks]
impl Window {
    #[template_callback]
    fn handle_add_client_pressed(&self, _button: &Button) {
        self.obj().request_client_create();
    }

    #[template_callback]
    fn handle_copy_hostname(&self, _: &Button) {
        if let Ok(hostname) = hostname::get() {
            let display = gdk::Display::default().unwrap();
            let clipboard = display.clipboard();
            let hostname = hostname.to_str().expect("hostname: invalid utf8");
            let port = self.settings.borrow().port;
            clipboard.set_text(&format!("{hostname}:{port}"));
            let icon = self.hostname_copy_icon.clone();
            icon.set_icon_name(Some("emblem-ok-symbolic"));
            icon.set_css_classes(&["success"]);
            glib::spawn_future_local(clone!(
                #[weak]
                icon,
                async move {
                    glib::timeout_future_seconds(1).await;
                    icon.set_icon_name(Some("edit-copy-symbolic"));
                    icon.set_css_classes(&[]);
                }
            ));
        }
    }

    #[template_callback]
    fn handle_copy_fingerprint(&self, button: &Button) {
        let fingerprint = self
            .local_fingerprint
            .borrow()
            .clone()
            .unwrap_or_else(|| self.fingerprint_row.property("subtitle"));
        let display = gdk::Display::default().unwrap();
        let clipboard = display.clipboard();
        clipboard.set_text(&fingerprint);
        button.set_icon_name("emblem-ok-symbolic");
        button.set_css_classes(&["success"]);
        glib::spawn_future_local(clone!(
            #[weak]
            button,
            async move {
                glib::timeout_future_seconds(1).await;
                button.set_icon_name("edit-copy-symbolic");
                button.set_css_classes(&[]);
            }
        ));
    }

    #[template_callback]
    fn handle_emulation(&self) {
        // On macOS the emulation_status_row is hidden — capture_status_row
        // acts as the shared warning (see update_capture_emulation_status).
        // This handler still fires for the non-macOS platforms where the
        // emulation row is distinct.
        self.obj().request_emulation();
    }

    #[template_callback]
    fn handle_capture(&self) {
        #[cfg(target_os = "macos")]
        {
            use crate::macos_privacy;
            if macos_privacy::accessibility_granted() {
                // AX granted but the row is still visible => the daemon
                // subprocess bailed before AX was in place and needs a
                // fresh process.
                log::info!("capture row clicked in relaunch-required state");
                let Some(app) = self.obj().application() else {
                    log::error!("failed to relaunch: window has no application");
                    self.obj().show_toast("Failed to relaunch Mouskip");
                    return;
                };
                match macos_privacy::relaunch_bundle() {
                    Ok(()) => app.quit(),
                    Err(error) => {
                        log::error!("failed to schedule app relaunch: {error}");
                        self.obj().show_toast("Failed to relaunch Mouskip");
                    }
                }
                return;
            }
            log::info!("capture row clicked in AX-missing state, opening pane");
            macos_privacy::open_accessibility_settings();
        }
        self.obj().request_capture();
    }

    #[template_callback]
    fn handle_toggle_authorized(&self, _button: &Button) {
        let revealer = self.auth_revealer.get();
        revealer.set_reveal_child(!revealer.reveals_child());
    }

    #[template_callback]
    fn handle_add_cert_fingerprint(&self, _button: &Button) {
        self.obj().open_fingerprint_dialog(None);
    }
}

impl ObjectImpl for Window {
    fn dispose(&self) {
        self.obj().clear_authorization_dialogs();
        self.daemon_client.borrow_mut().take();
    }

    fn constructed(&self) {
        if let Ok(hostname) = hostname::get() {
            let hostname = hostname.to_str().expect("hostname: invalid utf8");
            self.hostname_label.set_text(hostname);
            self.topology_hostname_label.set_text(hostname);
        }
        self.parent_constructed();
        self.settings
            .replace(crate::settings_window::SettingsValues {
                clipboard_enabled: true,
                invert_scroll: false,
                mouse_sensitivity: 1.0,
                port: DEFAULT_PORT,
                ..Default::default()
            });
        let obj = self.obj();
        obj.setup_icon();
        obj.setup_clients();
        obj.setup_authorized();
        obj.refresh_topology();

        let close_scrim = gtk::GestureClick::new();
        close_scrim.set_propagation_phase(gtk::PropagationPhase::Target);
        let revealer = self.auth_revealer.get().downgrade();
        close_scrim.connect_pressed(move |_, _, _, _| {
            if let Some(revealer) = revealer.upgrade() {
                revealer.set_reveal_child(false);
            }
        });
        self.auth_scrim.add_controller(close_scrim);
    }
}

impl WidgetImpl for Window {}
impl WindowImpl for Window {}
impl ApplicationWindowImpl for Window {}
impl AdwApplicationWindowImpl for Window {}
