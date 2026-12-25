mod authorization;
mod imp;

use std::{collections::HashMap, time::Instant};

use adw::prelude::*;
use adw::subclass::prelude::*;
use glib::{Object, clone};
use gtk::{
    NoSelection, gio,
    glib::{self, closure_local},
};

use crate::i18n::gettext;
use mouskip_brand as brand;

use lan_mouse_ipc::{ClientConfig, ClientHandle, ClientState, FrontendRequest, Position};

use crate::{
    authorization_window::AuthorizationWindow,
    fingerprint_window::FingerprintWindow,
    key_object::KeyObject,
    key_row::KeyRow,
    settings_window::{SettingsValues, SettingsWindow},
};

use super::{client_object::ClientObject, client_row::ClientRow};

#[cfg(target_os = "macos")]
fn set_button_content_label(button: &gtk::Button, label: &str) {
    // The Reenable/Grant/Relaunch button wraps its icon+label in an
    // AdwButtonContent (see window.ui). Walk into it and swap the label
    // rather than GtkButton::set_label, which would replace the content
    // widget and drop the icon.
    if let Some(content) = button.child().and_downcast::<adw::ButtonContent>() {
        content.set_label(label);
    }
}

glib::wrapper! {
    pub struct Window(ObjectSubclass<imp::Window>)
        @extends adw::ApplicationWindow, gtk::Window, gtk::Widget,
        @implements gio::ActionGroup, gio::ActionMap, gtk::Accessible, gtk::Buildable,
                    gtk::ConstraintTarget, gtk::Native, gtk::Root, gtk::ShortcutManager;
}

impl Window {
    pub(super) fn new(app: &adw::Application, conn: crate::daemon_client::DaemonClient) -> Self {
        let window: Self = Object::builder().property("application", app).build();
        window.imp().daemon_client.borrow_mut().replace(conn);
        window.connect_close_request(|window| {
            window.clear_authorization_dialogs();
            for (_, detail_row) in window.imp().client_details.borrow().values() {
                detail_row.flush_pending_edits();
            }
            let details = window
                .imp()
                .client_details
                .borrow_mut()
                .drain()
                .map(|(_, (detail, _))| detail)
                .collect::<Vec<_>>();
            for detail in details {
                detail.close();
            }
            for index in 0..window.clients().n_items() {
                if let Some(row) = window.row_by_idx(index as i32) {
                    row.flush_pending_edits();
                }
            }
            glib::Propagation::Proceed
        });
        window
    }

    fn clients(&self) -> gio::ListStore {
        self.imp()
            .clients
            .borrow()
            .clone()
            .expect("Could not get clients")
    }

    fn authorized(&self) -> gio::ListStore {
        self.imp()
            .authorized
            .borrow()
            .clone()
            .expect("Could not get authorized")
    }

    fn client_by_idx(&self, idx: u32) -> Option<ClientObject> {
        self.clients().item(idx).map(|o| o.downcast().unwrap())
    }

    fn authorized_by_idx(&self, idx: u32) -> Option<KeyObject> {
        self.authorized().item(idx).map(|o| o.downcast().unwrap())
    }

    fn row_by_idx(&self, idx: i32) -> Option<ClientRow> {
        self.imp()
            .client_list
            .get()
            .row_at_index(idx)
            .map(|o| o.downcast().expect("expected ClientRow"))
    }

    fn setup_authorized(&self) {
        let store = gio::ListStore::new::<KeyObject>();
        self.imp().authorized.replace(Some(store));
        let selection_model = NoSelection::new(Some(self.authorized()));
        self.imp().authorized_list.bind_model(
            Some(&selection_model),
            clone!(
                #[weak(rename_to = window)]
                self,
                #[upgrade_or_panic]
                move |obj| {
                    let key_obj = obj.downcast_ref().expect("object of type `KeyObject`");
                    let row = window.create_key_row(key_obj);
                    row.connect_closure(
                        "request-delete",
                        false,
                        closure_local!(
                            #[strong]
                            window,
                            move |row: KeyRow| {
                                if let Some(key_obj) = window.authorized_by_idx(row.index() as u32)
                                {
                                    window.request_fingerprint_remove(key_obj.get_fingerprint());
                                }
                            }
                        ),
                    );
                    row.upcast()
                }
            ),
        )
    }

    fn client_for_row(&self, row: &ClientRow) -> Option<ClientObject> {
        row.client_handle()
            .and_then(|handle| self.client_object_for_handle(handle))
    }

    fn connect_client_row(&self, row: &ClientRow) {
        row.connect_closure(
            "request-hostname-change",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow, hostname: String| {
                    log::debug!("request-hostname-change");
                    if let Some(client) = window.client_for_row(&row) {
                        let hostname = Some(hostname).filter(|s| !s.is_empty());
                        /* changed in response to FrontendEvent
                         * -> do not request additional update */
                        window.request(FrontendRequest::UpdateHostname(client.handle(), hostname));
                    }
                }
            ),
        );
        row.connect_closure(
            "request-port-change",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow, port: u32| {
                    if let Some(client) = window.client_for_row(&row) {
                        window.request(FrontendRequest::UpdatePort(client.handle(), port as u16));
                    }
                }
            ),
        );
        row.connect_closure(
            "request-activate",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow, active: bool| {
                    if let Some(client) = window.client_for_row(&row) {
                        log::debug!(
                            "request: {} client",
                            if active { "activating" } else { "deactivating" }
                        );
                        window.request(FrontendRequest::Activate(client.handle(), active));
                    }
                }
            ),
        );
        row.connect_closure(
            "request-delete",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow| {
                    if let Some(client) = window.client_for_row(&row) {
                        window.request(FrontendRequest::Delete(client.handle()));
                    }
                }
            ),
        );
        row.connect_closure(
            "request-dns",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow| {
                    if let Some(client) = window.client_for_row(&row) {
                        window.request(FrontendRequest::ResolveDns(client.get_data().handle));
                    }
                }
            ),
        );
        row.connect_closure(
            "request-position-change",
            false,
            closure_local!(
                #[strong(rename_to = window)]
                self,
                move |row: ClientRow, pos_idx: u32| {
                    if let Some(client) = window.client_for_row(&row) {
                        let position = match pos_idx {
                            0 => Position::Left,
                            1 => Position::Right,
                            2 => Position::Top,
                            _ => Position::Bottom,
                        };
                        let current_handle = client.handle();
                        let old_position = Window::parse_position(&client.get_data().position);
                        let occupant = window
                            .clients()
                            .iter::<ClientObject>()
                            .filter_map(Result::ok)
                            .find(|other| {
                                other.handle() != current_handle
                                    && Window::parse_position(&other.get_data().position)
                                        == position
                            });
                        if let Some(other) = occupant {
                            let name = other
                                .get_data()
                                .hostname
                                .unwrap_or_else(|| crate::i18n::gettext("device"));
                            window.request(FrontendRequest::UpdatePosition(
                                other.handle(),
                                old_position,
                            ));
                            window.show_toast(
                                crate::i18n::tr(
                                    "swapped positions with {device}",
                                    &[("device", &name)],
                                )
                                .as_str(),
                            );
                        }
                        window.request(FrontendRequest::UpdatePosition(current_handle, position));
                        window.refresh_topology();
                    }
                }
            ),
        );
    }

    fn setup_clients(&self) {
        let model = gio::ListStore::new::<ClientObject>();
        self.imp().clients.replace(Some(model));

        let selection_model = NoSelection::new(Some(self.clients()));
        self.imp().client_list.bind_model(
            Some(&selection_model),
            clone!(
                #[weak(rename_to = window)]
                self,
                #[upgrade_or_panic]
                move |obj| {
                    let client_object = obj
                        .downcast_ref()
                        .expect("Expected object of type `ClientObject`.");
                    let row = window.create_client_row(client_object);
                    window.connect_client_row(&row);
                    row.upcast()
                }
            ),
        );
    }

    fn setup_icon(&self) {
        self.set_icon_name(Some(brand::APP_ICON_NAME));
    }

    /// workaround for a bug in libadwaita that shows an ugly line beneath
    /// the last element if a placeholder is set.
    /// https://gitlab.gnome.org/GNOME/gtk/-/merge_requests/6308
    fn update_placeholder_visibility(&self) {
        let visible = self.clients().n_items() == 0;
        let placeholder = self.imp().client_placeholder.get();
        self.imp().client_list.set_placeholder(match visible {
            true => Some(&placeholder),
            false => None,
        });
    }

    fn update_auth_placeholder_visibility(&self) {
        let visible = self.authorized().n_items() == 0;
        let placeholder = self.imp().authorized_placeholder.get();
        self.imp().authorized_list.set_placeholder(match visible {
            true => Some(&placeholder),
            false => None,
        });
    }

    fn clear_slot(slot: &gtk::Box) {
        while let Some(child) = slot.first_child() {
            slot.remove(&child);
        }
    }

    fn position_label(position: Position) -> String {
        crate::i18n::gettext(match position {
            Position::Left => "Left",
            Position::Right => "Right",
            Position::Top => "Top",
            Position::Bottom => "Bottom",
        })
    }

    fn parse_position(value: &str) -> Position {
        match value {
            "right" => Position::Right,
            "top" => Position::Top,
            "bottom" => Position::Bottom,
            _ => Position::Left,
        }
    }

    fn empty_topology_slot(&self, position: Position) -> gtk::Button {
        let label = gtk::Label::new(Some(&crate::i18n::tr(
            "Add on the {position}",
            &[("position", &Self::position_label(position))],
        )));
        label.add_css_class("dim-label");
        let content = gtk::Box::new(gtk::Orientation::Vertical, 4);
        content.set_valign(gtk::Align::Center);
        content.set_halign(gtk::Align::Center);
        let plus = gtk::Label::new(Some("+"));
        plus.add_css_class("topology-plus");
        content.append(&plus);
        content.append(&label);
        let button = gtk::Button::new();
        button.set_child(Some(&content));
        button.add_css_class("topology-empty");
        button.set_size_request(146, -1);
        button.connect_clicked(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_| {
                window
                    .imp()
                    .pending_positions
                    .borrow_mut()
                    .push_back(position);
                window.request_client_create();
            }
        ));
        button
    }

    fn client_topology_card(&self, client: &ClientObject) -> gtk::Box {
        let data = client.get_data();
        let position = Self::parse_position(&data.position);
        let name = data
            .hostname
            .clone()
            .unwrap_or_else(|| crate::i18n::gettext("Unnamed device"));

        let icon = gtk::Image::from_icon_name("computer-symbolic");
        icon.set_pixel_size(22);
        icon.set_size_request(38, -1);
        icon.set_halign(gtk::Align::Center);
        icon.add_css_class("node-icon");
        let name_label = gtk::Label::new(Some(&name));
        name_label.add_css_class("topology-device-name");
        name_label.set_ellipsize(gtk::pango::EllipsizeMode::End);
        name_label.set_max_width_chars(14);
        let state = if data.active {
            crate::i18n::gettext("edge enabled")
        } else {
            crate::i18n::gettext("paused")
        };
        let sub_label = gtk::Label::new(Some(&format!(
            "{} · {}",
            Self::position_label(position),
            state
        )));
        sub_label.add_css_class("dim-label");
        sub_label.add_css_class("topology-device-subtitle");

        let text_box = gtk::Box::new(gtk::Orientation::Vertical, 2);
        text_box.set_halign(gtk::Align::Center);
        text_box.append(&name_label);
        text_box.append(&sub_label);

        let switch = gtk::Switch::new();
        switch.set_active(data.active);
        switch.set_state(data.active);
        switch.set_valign(gtk::Align::Center);
        switch.set_halign(gtk::Align::Center);
        let handle = data.handle;
        switch.connect_state_set(glib::clone!(
            #[weak(rename_to = window)]
            self,
            #[upgrade_or]
            glib::Propagation::Proceed,
            move |_, state| {
                window.request(FrontendRequest::Activate(handle, state));
                glib::Propagation::Stop
            }
        ));

        let content = gtk::Box::new(gtk::Orientation::Vertical, 6);
        content.set_halign(gtk::Align::Center);
        content.set_valign(gtk::Align::Center);
        content.append(&icon);
        content.append(&text_box);
        content.append(&switch);

        let card = gtk::Box::new(gtk::Orientation::Vertical, 0);
        card.append(&content);
        card.add_css_class("topology-device");
        if data.active {
            card.add_css_class("active");
        }
        card.set_size_request(196, -1);
        card.set_focusable(true);
        let click = gtk::GestureClick::new();
        click.set_propagation_phase(gtk::PropagationPhase::Bubble);
        click.connect_released(glib::clone!(
            #[weak(rename_to = window)]
            self,
            #[weak]
            switch,
            move |gesture, _, x, y| {
                if let Some(card) = gesture
                    .widget()
                    .and_then(|widget| widget.downcast::<gtk::Box>().ok())
                {
                    let point = gtk::graphene::Point::new(x as f32, y as f32);
                    if switch
                        .compute_bounds(&card)
                        .is_some_and(|bounds| bounds.contains_point(&point))
                    {
                        return;
                    }
                }
                window.reveal_client(handle);
            }
        ));
        card.add_controller(click);
        let keys = gtk::EventControllerKey::new();
        keys.connect_key_pressed(glib::clone!(
            #[weak(rename_to = window)]
            self,
            #[weak]
            card,
            #[upgrade_or]
            glib::Propagation::Proceed,
            move |_, key, _, _| {
                if (key == gtk::gdk::Key::Return || key == gtk::gdk::Key::space) && card.has_focus()
                {
                    window.reveal_client(handle);
                    glib::Propagation::Stop
                } else {
                    glib::Propagation::Proceed
                }
            }
        ));
        card.add_controller(keys);
        card
    }

    fn reveal_client(&self, handle: ClientHandle) {
        if let Some((detail, _)) = self.imp().client_details.borrow().get(&handle) {
            detail.present();
            return;
        }
        let Some(client) = self.client_object_for_handle(handle) else {
            return;
        };
        let row = self.create_client_row(&client);
        self.connect_client_row(&row);
        row.set_expanded(true);

        let list = gtk::ListBox::new();
        list.set_selection_mode(gtk::SelectionMode::None);
        list.add_css_class("boxed-list");
        list.append(&row);

        let body = gtk::Box::new(gtk::Orientation::Vertical, 12);
        body.set_margin_start(18);
        body.set_margin_end(18);
        body.set_margin_top(18);
        body.set_margin_bottom(18);
        body.append(&list);

        let scroll = gtk::ScrolledWindow::new();
        scroll.set_hscrollbar_policy(gtk::PolicyType::Never);
        scroll.set_propagate_natural_height(true);
        scroll.set_child(Some(&body));

        let content = gtk::Box::new(gtk::Orientation::Vertical, 0);
        let header = adw::HeaderBar::new();
        header.add_css_class("flat");
        content.append(&header);
        content.append(&scroll);

        let detail = adw::Window::new();
        let name = client
            .get_data()
            .hostname
            .unwrap_or_else(|| crate::i18n::gettext("Unnamed device"));
        detail.set_title(Some(&name));
        detail.set_default_size(430, 330);
        detail.set_transient_for(Some(self));
        detail.set_modal(true);
        detail.set_content(Some(&content));

        let parent = self.downgrade();
        let row_weak = row.downgrade();
        detail.connect_close_request(move |_| {
            if let Some(row) = row_weak.upgrade() {
                row.flush_pending_edits();
                row.unbind();
            }
            if let Some(parent) = parent.upgrade() {
                parent.imp().client_details.borrow_mut().remove(&handle);
            }
            glib::Propagation::Proceed
        });
        self.imp()
            .client_details
            .borrow_mut()
            .insert(handle, (detail.clone(), row));
        detail.present();
    }

    pub(super) fn refresh_topology(&self) {
        let imp = self.imp();
        let slots = [
            (Position::Top, imp.topology_top_slot.get()),
            (Position::Left, imp.topology_left_slot.get()),
            (Position::Right, imp.topology_right_slot.get()),
            (Position::Bottom, imp.topology_bottom_slot.get()),
        ];
        for (_, slot) in &slots {
            Self::clear_slot(slot);
        }
        let clients = self
            .clients()
            .iter::<ClientObject>()
            .filter_map(Result::ok)
            .collect::<Vec<_>>();
        for (position, slot) in &slots {
            let matching = clients
                .iter()
                .filter(|client| Self::parse_position(&client.get_data().position) == *position)
                .collect::<Vec<_>>();
            if matching.is_empty() {
                slot.append(&self.empty_topology_slot(*position));
            } else {
                for client in matching {
                    slot.append(&self.client_topology_card(client));
                }
            }
        }
        let active = clients
            .iter()
            .filter(|client| client.get_data().active)
            .count();
        let ready = imp.capture_active.get() && imp.emulation_active.get();
        let status = if ready {
            if active == 1 {
                crate::i18n::gettext("1 device ready")
            } else {
                crate::i18n::tr("{count} devices ready", &[("count", &active.to_string())])
            }
        } else {
            crate::i18n::gettext("input sharing needs attention")
        };
        imp.topology_status.set_label(&status);
        if let Ok(hostname) = hostname::get() {
            if let Some(hostname) = hostname.to_str() {
                imp.topology_hostname_label.set_label(hostname);
            }
        }
    }

    fn create_client_row(&self, client_object: &ClientObject) -> ClientRow {
        let row = ClientRow::new(client_object);
        row.bind(client_object);
        row
    }

    fn create_key_row(&self, key_object: &KeyObject) -> KeyRow {
        let row = KeyRow::new();
        row.bind(key_object);
        row
    }

    pub(super) fn new_client(
        &self,
        handle: ClientHandle,
        client: ClientConfig,
        state: ClientState,
    ) {
        let client = ClientObject::new(handle, client, state.clone());
        self.clients().append(&client);
        self.update_placeholder_visibility();
        self.update_dns_state(handle, !state.ips.is_empty());
        if let Some(position) = self.imp().pending_positions.borrow_mut().pop_front() {
            self.request(FrontendRequest::UpdatePosition(handle, position));
        }
        self.refresh_topology();
    }

    pub(super) fn update_client_list(
        &self,
        clients: Vec<(ClientHandle, ClientConfig, ClientState)>,
    ) {
        for (handle, client, state) in clients {
            if self.client_idx(handle).is_some() {
                self.update_client_config(handle, client);
                self.update_client_state(handle, state);
            } else {
                self.new_client(handle, client, state);
            }
        }
    }

    pub(super) fn update_port(&self, _port: u16, msg: Option<String>) {
        if let Some(msg) = msg {
            self.show_toast(msg.as_str());
        }
    }

    fn client_idx(&self, handle: ClientHandle) -> Option<usize> {
        self.clients()
            .iter::<ClientObject>()
            .position(|c| c.ok().map(|c| c.handle() == handle).unwrap_or_default())
    }

    pub(super) fn delete_client(&self, handle: ClientHandle) {
        let Some(idx) = self.client_idx(handle) else {
            log::warn!("could not find client with handle {handle}");
            return;
        };

        let detail = self.imp().client_details.borrow_mut().remove(&handle);
        if let Some((detail, _)) = detail {
            detail.close();
        }
        self.clients().remove(idx as u32);
        if self.clients().n_items() == 0 {
            self.update_placeholder_visibility();
        }
        self.refresh_topology();
    }

    pub(super) fn update_client_config(&self, handle: ClientHandle, client: ClientConfig) {
        let Some(row) = self.row_for_handle(handle) else {
            log::warn!("could not find row for handle {handle}");
            return;
        };
        if let Some((detail, _)) = self.imp().client_details.borrow().get(&handle) {
            let title = client
                .hostname
                .clone()
                .unwrap_or_else(|| crate::i18n::gettext("Unnamed device"));
            detail.set_title(Some(&title));
        }
        row.set_hostname(client.hostname);
        row.set_port(client.port);
        row.set_position(client.pos);
        self.refresh_topology();
    }

    pub(super) fn update_client_state(&self, handle: ClientHandle, state: ClientState) {
        let Some(row) = self.row_for_handle(handle) else {
            log::warn!("could not find row for handle {handle}");
            return;
        };
        let Some(client_object) = self.client_object_for_handle(handle) else {
            log::warn!("could not find row for handle {handle}");
            return;
        };

        /* activation state */
        row.set_active(state.active);

        /* dns state */
        client_object.set_resolving(state.resolving);

        self.update_dns_state(handle, !state.ips.is_empty());
        let ips = state
            .ips
            .into_iter()
            .map(|ip| ip.to_string())
            .collect::<Vec<_>>();
        client_object.set_ips(ips);

        /* peer build version (drives the version-match indicator) */
        client_object.set_property(
            "peer-commit",
            crate::client_object::peer_commit_to_string(state.peer_commit),
        );
        row.refresh_version_status();
        self.refresh_topology();
    }

    fn client_object_for_handle(&self, handle: ClientHandle) -> Option<ClientObject> {
        self.client_idx(handle)
            .and_then(|i| self.client_by_idx(i as u32))
    }

    fn row_for_handle(&self, handle: ClientHandle) -> Option<ClientRow> {
        if let Some((_, row)) = self.imp().client_details.borrow().get(&handle) {
            return Some(row.clone());
        }
        self.client_idx(handle)
            .and_then(|i| self.row_by_idx(i as i32))
    }

    fn update_dns_state(&self, handle: ClientHandle, resolved: bool) {
        if let Some(client_row) = self.row_for_handle(handle) {
            client_row.set_dns_state(resolved);
        }
    }

    fn request_capture(&self) {
        self.request(FrontendRequest::EnableCapture);
    }

    fn request_emulation(&self) {
        self.request(FrontendRequest::EnableEmulation);
    }

    fn request_client_create(&self) {
        if self.imp().pending_positions.borrow().is_empty() {
            let occupied = self
                .clients()
                .iter::<ClientObject>()
                .filter_map(Result::ok)
                .map(|client| Self::parse_position(&client.get_data().position))
                .collect::<Vec<_>>();
            if let Some(position) = [
                Position::Left,
                Position::Right,
                Position::Top,
                Position::Bottom,
            ]
            .into_iter()
            .find(|position| !occupied.contains(position))
            {
                self.imp()
                    .pending_positions
                    .borrow_mut()
                    .push_back(position);
            } else {
                self.show_toast(&crate::i18n::gettext(
                    "all sides are occupied; the new device will share the left edge",
                ));
            }
        }
        self.request(FrontendRequest::Create);
    }

    fn open_fingerprint_dialog(&self, fp: Option<String>) {
        if !self.imp().daemon_ready.get() {
            return;
        }
        if let Some(editor) = self.imp().fingerprint_window.borrow().as_ref() {
            editor.present();
            return;
        }
        if fp.is_none() {
            if let Some(prompt) = self.imp().authorization_window.borrow().as_ref() {
                prompt.present();
                return;
            }
        }
        let window = FingerprintWindow::new(fp);
        window.set_transient_for(Some(self));
        window.connect_closure(
            "confirm-clicked",
            false,
            closure_local!(
                #[weak(rename_to = parent)]
                self,
                move |w: FingerprintWindow, desc: String, fp: String| {
                    if parent.imp().fingerprint_window.borrow().as_ref() != Some(&w)
                        || !parent.imp().daemon_ready.get()
                    {
                        return;
                    }
                    // Keep the description/fingerprint draft open on a full or
                    // disconnected request queue; closing is not a success signal.
                    if parent.try_request(FrontendRequest::AuthorizeKey(desc, fp)) {
                        w.close();
                    }
                }
            ),
        );
        let parent = self.downgrade();
        window.connect_close_request(move |w| {
            if let Some(parent) = parent.upgrade() {
                if parent.imp().fingerprint_window.borrow().as_ref() == Some(w) {
                    parent.imp().fingerprint_window.borrow_mut().take();
                    parent
                        .imp()
                        .authorization_queue
                        .borrow_mut()
                        .complete(Instant::now());
                    parent.schedule_authorization();
                }
            }
            glib::Propagation::Proceed
        });
        self.imp().fingerprint_window.replace(Some(window.clone()));
        window.present();
    }

    fn request_fingerprint_remove(&self, fp: String) {
        self.request(FrontendRequest::RemoveAuthorizedKey(fp));
    }

    pub(crate) fn request(&self, request: FrontendRequest) {
        self.try_request(request);
    }

    fn try_request(&self, request: FrontendRequest) -> bool {
        if let FrontendRequest::WindowIdentifier(identifier) = &request {
            self.imp()
                .window_identifier
                .replace(Some(identifier.clone()));
            if self.daemon_generation() == 0 {
                return true;
            }
        }
        let edit = match &request {
            FrontendRequest::UpdateHostname(handle, _) => Some((*handle, true)),
            FrontendRequest::UpdatePort(handle, _) => Some((*handle, false)),
            _ => None,
        };
        let result = self
            .imp()
            .daemon_client
            .borrow()
            .as_ref()
            .ok_or("Service unavailable")
            .and_then(|client| client.request(self.daemon_generation(), request));
        if let Err(error) = result {
            if let Some((handle, hostname)) = edit {
                if let Some(row) = self.row_for_handle(handle) {
                    row.reject_edit_submission(hostname);
                }
            }
            self.show_toast(&gettext(error));
            return false;
        }
        true
    }

    pub(super) fn stop_daemon_client(&self) {
        self.imp().daemon_ready.set(false);
        self.clear_authorization_dialogs();
        self.imp().daemon_client.borrow_mut().take();
    }

    pub(super) fn daemon_worker_stopped(&self) {
        self.daemon_disconnected("IPC worker stopped. Relaunch the frontend to reconnect.");
        self.imp()
            .connection_row
            .set_title(&gettext("Service connection stopped"));
    }

    pub(super) fn daemon_generation(&self) -> u64 {
        self.imp().daemon_generation.get()
    }

    pub(super) fn daemon_connected(&self, generation: u64) {
        self.imp().daemon_ready.set(false);
        self.clear_authorization_dialogs();
        self.imp().daemon_generation.set(generation);
        self.imp()
            .connection_row
            .set_title(&gettext("Synchronizing service state"));
        self.imp()
            .connection_row
            .set_subtitle(&gettext("Waiting for current settings"));
        self.imp().connection_row.set_visible(true);
        self.imp().service_controls.set_sensitive(false);
        let identifier = self.imp().window_identifier.borrow().clone();
        if let Some(identifier) = identifier {
            self.request(FrontendRequest::WindowIdentifier(identifier));
        }
    }

    pub(super) fn daemon_synced(&self) {
        self.imp().daemon_ready.set(true);
        self.present_next_authorization();
        self.imp().connection_row.set_visible(false);
        self.imp().service_controls.set_sensitive(true);
        if let Some(settings) = self.imp().settings_window.borrow().as_ref() {
            settings.set_daemon_available(true);
        }
    }

    pub(super) fn daemon_disconnected(&self, error: &str) {
        self.imp().daemon_generation.set(0);
        self.imp().daemon_ready.set(false);
        self.imp()
            .connection_row
            .set_title(&gettext("Service disconnected — reconnecting"));
        self.imp().connection_row.set_subtitle(&gettext(error));
        self.imp().connection_row.set_visible(true);
        self.imp().service_controls.set_sensitive(false);
        self.imp().auth_revealer.set_reveal_child(false);
        let details = self
            .imp()
            .client_details
            .borrow_mut()
            .drain()
            .map(|(_, (detail, _))| detail)
            .collect::<Vec<_>>();
        for detail in details {
            detail.close();
        }
        self.clients().remove_all();
        self.authorized().remove_all();
        self.refresh_topology();
        self.update_placeholder_visibility();
        self.update_auth_placeholder_visibility();
        self.set_pk_fp(&gettext("Service disconnected"));
        self.reset_file_transfers(Vec::new());
        self.imp().transfer_revealer.set_reveal_child(false);
        self.set_capture(false);
        self.set_emulation(false);
        if let Some(settings) = self.imp().settings_window.borrow().as_ref() {
            settings.set_daemon_available(false);
        }
        self.clear_authorization_dialogs();
    }

    /// user-facing hint — routed by the configured notification mode:
    /// "app" shows the in-window banner, "system" an OS notification
    /// (which still reaches the user while the window is hidden to the
    /// tray), "both" shows both. Identical texts are suppressed inside
    /// a dedup window: a persistent failure (e.g. an unreachable peer)
    /// would otherwise pile up toasts the user cannot dismiss fast
    /// enough.
    pub(super) fn show_toast(&self, msg: &str) {
        {
            let mut recent = self.imp().recent_toasts.borrow_mut();
            let now = std::time::Instant::now();
            if recent
                .get(msg)
                .is_some_and(|t| now.duration_since(*t) < std::time::Duration::from_secs(10))
            {
                return;
            }
            recent.insert(msg.to_string(), now);
        }
        let mode = self.imp().settings.borrow().notification_mode.clone();
        let mode = if mode.is_empty() {
            "app"
        } else {
            mode.as_str()
        };
        if mode != "system" {
            self.add_toast(adw::Toast::new(msg));
        }
        if mode == "system" || mode == "both" {
            if let Some(app) = self.application() {
                let notification = gio::Notification::new(&gettext(brand::APP_NAME));
                notification.set_body(Some(msg));
                app.send_notification(None, &notification);
            }
        }
    }

    pub(super) fn add_toast(&self, toast: adw::Toast) {
        let toast_overlay = &self.imp().toast_overlay;
        toast_overlay.add_toast(toast);
    }

    pub(super) fn set_capture(&self, active: bool) {
        self.imp().capture_active.replace(active);
        self.update_capture_emulation_status();
        self.refresh_topology();
    }

    pub(super) fn set_emulation(&self, active: bool) {
        self.imp().emulation_active.replace(active);
        self.update_capture_emulation_status();
        self.refresh_topology();
    }

    #[cfg(target_os = "macos")]
    pub(super) fn refresh_capture_emulation_status(&self) {
        self.update_capture_emulation_status();
    }

    fn update_capture_emulation_status(&self) {
        let capture = self.imp().capture_active.get();
        let emulation = self.imp().emulation_active.get();

        #[cfg(target_os = "macos")]
        {
            // On macOS, capture and emulation share the same TCC gate
            // (Accessibility). Collapse to a single warning row —
            // emulation_status_row stays hidden and capture_status_row
            // doubles as the shared status indicator. Its text and
            // button mutate based on whether we're waiting for AX or
            // waiting for the user to relaunch the app.
            let anything_off = !capture || !emulation;
            self.imp().emulation_status_row.set_visible(false);
            self.imp().capture_status_row.set_visible(anything_off);
            self.imp().capture_emulation_group.set_visible(anything_off);

            if anything_off {
                self.update_macos_warning_row_text();
            }
        }

        #[cfg(not(target_os = "macos"))]
        {
            self.imp().capture_status_row.set_visible(!capture);
            self.imp().emulation_status_row.set_visible(!emulation);
            self.imp()
                .capture_emulation_group
                .set_visible(!capture || !emulation);
        }
    }

    #[cfg(target_os = "macos")]
    fn update_macos_warning_row_text(&self) {
        let row = &self.imp().capture_status_row;
        let button = &self.imp().input_capture_button;

        if crate::macos_privacy::accessibility_granted() {
            // AX granted but capture/emulation still off → the daemon
            // subprocess bailed at startup and needs a fresh process to
            // re-initialize with the new grant in place.
            row.set_title("relaunch required");
            row.set_subtitle("Accessibility granted — restart to activate capture and emulation");
            set_button_content_label(button, "Relaunch");
        } else {
            // AX missing → send the user to System Settings.
            row.set_title("input capture is disabled");
            row.set_subtitle("grant Accessibility permission to enable");
            set_button_content_label(button, "Grant");
        }
    }

    pub(super) fn set_authorized_keys(&self, fingerprints: HashMap<String, String>) {
        let active_authorized = self
            .imp()
            .authorization_queue
            .borrow_mut()
            .set_authorized(fingerprints.keys().cloned().collect());
        let authorized = self.authorized();
        // clear list
        authorized.remove_all();
        // insert fingerprints
        for (fingerprint, description) in fingerprints {
            let key_obj = KeyObject::new(description, fingerprint);
            authorized.append(&key_obj);
        }
        self.update_auth_placeholder_visibility();
        if active_authorized {
            let editor = self.imp().fingerprint_window.borrow().clone();
            let prompt = self.imp().authorization_window.borrow().clone();
            if let Some(editor) = editor {
                editor.close();
            } else if let Some(prompt) = prompt {
                prompt.close();
            }
        }
    }

    pub(super) fn set_pk_fp(&self, fingerprint: &str) {
        self.imp()
            .local_fingerprint
            .replace(Some(fingerprint.to_string()));
        let parts = fingerprint.split(':').collect::<Vec<_>>();
        let display = if parts.len() == 32 && parts.iter().all(|part| part.len() == 2) {
            format!("{}\n{}", parts[..16].join(":"), parts[16..].join(":"))
        } else {
            fingerprint.to_string()
        };
        self.imp().fingerprint_row.set_subtitle(&display);
    }

    /// Update tray status; the daemon owns transfer notifications and history.
    pub(super) fn reset_file_transfers(&self, records: Vec<lan_mouse_ipc::FileTransfer>) {
        self.ensure_file_transfers();
        if let Some(view) = self.imp().file_transfers.borrow_mut().as_mut() {
            view.reset(records);
        }
    }
    pub(super) fn update_file_transfer(&self, record: lan_mouse_ipc::FileTransfer) {
        self.ensure_file_transfers();
        if let Some(view) = self.imp().file_transfers.borrow_mut().as_mut() {
            view.update(record);
        }
    }
    fn ensure_file_transfers(&self) {
        let mut state = self.imp().file_transfers.borrow_mut();
        if state.is_none() {
            *state = Some(crate::file_transfers::FileTransfers::default());
        }
    }

    pub(super) fn update_clipboard_progress(&self, incoming: bool, received: u64, total: u64) {
        let imp = self.imp();
        if total == 0 || received >= total {
            imp.transfer_revealer.set_reveal_child(false);
            return;
        }
        imp.transfer_label.set_label(&if incoming {
            gettext("Receiving…")
        } else {
            gettext("Sending…")
        });
        let fraction = received as f64 / total as f64;
        imp.transfer_bar.set_fraction(fraction);
        imp.transfer_bar
            .set_text(Some(&format!("{:.0}%", fraction * 100.0)));
        imp.transfer_revealer.set_reveal_child(true);
    }

    /// store the settings state pushed by the daemon and apply it to an
    /// open settings window, if any
    pub(super) fn update_settings(&self, values: SettingsValues) {
        if let Some(w) = self.imp().settings_window.borrow().as_ref() {
            w.update_values(&values);
        }
        self.imp().settings.replace(values);
    }

    /// directory received clipboard files are written to, as last
    /// reported by the daemon
    pub(super) fn download_dir(&self) -> String {
        self.imp().settings.borrow().download_dir.clone()
    }

    pub(crate) fn open_settings(&self) {
        if let Some(w) = self.imp().settings_window.borrow().as_ref() {
            w.present();
            return;
        }
        let settings_window = SettingsWindow::new();
        settings_window.set_transient_for(Some(self));
        settings_window.set_daemon_available(self.imp().daemon_ready.get());
        let values = self.imp().settings.borrow().clone();
        settings_window.update_values(&values);
        settings_window.connect_download_dir_activated(clone!(
            #[weak(rename_to = window)]
            self,
            move |dir| window.request(FrontendRequest::SetDownloadDir(Some(dir)))
        ));
        settings_window.connect_clipboard_toggled(clone!(
            #[weak(rename_to = window)]
            self,
            move |enabled| window.request(FrontendRequest::SetClipboardEnabled(enabled))
        ));
        settings_window.connect_software_cursor_toggled(clone!(
            #[weak(rename_to = window)]
            self,
            move |enabled| window.request(FrontendRequest::SetSoftwareCursor(enabled))
        ));
        settings_window.connect_invert_scroll_toggled(clone!(
            #[weak(rename_to = window)]
            self,
            move |invert| window.request(FrontendRequest::UpdateScrollingInversion(invert))
        ));
        settings_window.connect_sensitivity_changed(clone!(
            #[weak(rename_to = window)]
            self,
            move |sensitivity| {
                window.request(FrontendRequest::UpdateMouseSensitivity(sensitivity))
            }
        ));
        settings_window.connect_language_changed(clone!(
            #[weak(rename_to = window)]
            self,
            move |code| {
                window.request(FrontendRequest::SetLanguage(if code.is_empty() {
                    None
                } else {
                    Some(code.to_string())
                }))
            }
        ));
        settings_window.connect_port_changed(clone!(
            #[weak(rename_to = window)]
            self,
            move |port| window.request(FrontendRequest::ChangePort(port))
        ));
        settings_window.connect_key_repeat_changed(clone!(
            #[weak(rename_to = window)]
            self,
            move |delay, interval| {
                window.request(FrontendRequest::SetKeyRepeat { delay, interval })
            }
        ));
        settings_window.connect_notification_mode_changed(clone!(
            #[weak(rename_to = window)]
            self,
            move |mode| window.request(FrontendRequest::SetNotificationMode(mode.to_string()))
        ));
        self.imp()
            .settings_window
            .replace(Some(settings_window.clone()));
        settings_window.present();
    }

    pub(super) fn request_authorization(&self, fingerprint: &str) {
        if self.daemon_generation() == 0 {
            return;
        }
        self.imp()
            .authorization_queue
            .borrow_mut()
            .enqueue(fingerprint, Instant::now());
        self.present_next_authorization();
    }

    fn schedule_authorization(&self) {
        if self.imp().authorization_next.borrow().is_some() {
            return;
        }
        let parent = self.downgrade();
        let source = glib::idle_add_local_once(move || {
            if let Some(parent) = parent.upgrade() {
                parent.imp().authorization_next.borrow_mut().take();
                parent.present_next_authorization();
            }
        });
        self.imp().authorization_next.replace(Some(source));
    }

    fn clear_authorization_dialogs(&self) {
        if let Some(source) = self.imp().authorization_next.borrow_mut().take() {
            source.remove();
        }
        self.imp().authorization_queue.borrow_mut().clear();
        // Detach both before closing: callbacks cannot advance old queued prompts.
        let prompt = self.imp().authorization_window.borrow_mut().take();
        let editor = self.imp().fingerprint_window.borrow_mut().take();
        if let Some(prompt) = prompt {
            prompt.close();
        }
        if let Some(editor) = editor {
            editor.close();
        }
    }

    fn present_next_authorization(&self) {
        if !self.imp().daemon_ready.get()
            || self.imp().authorization_window.borrow().is_some()
            || self.imp().fingerprint_window.borrow().is_some()
        {
            return;
        }
        let Some(fingerprint) = self.imp().authorization_queue.borrow_mut().next() else {
            return;
        };
        let window = AuthorizationWindow::new(&fingerprint);
        window.set_transient_for(Some(self));
        window.connect_closure(
            "confirm-clicked",
            false,
            closure_local!(
                #[weak(rename_to = parent)]
                self,
                move |w: AuthorizationWindow, fp: String| {
                    if parent.imp().authorization_window.borrow().as_ref() != Some(&w)
                        || !parent.imp().daemon_ready.get()
                    {
                        return;
                    }
                    // Install the editor first, so closing the prompt preserves
                    // this active identity through description editing.
                    parent.open_fingerprint_dialog(Some(fp));
                    w.close();
                }
            ),
        );
        window.connect_closure(
            "cancel-clicked",
            false,
            closure_local!(move |w: AuthorizationWindow| {
                w.close();
            }),
        );
        let parent = self.downgrade();
        window.connect_close_request(move |w| {
            if let Some(parent) = parent.upgrade() {
                if parent.imp().authorization_window.borrow().as_ref() == Some(w) {
                    parent.imp().authorization_window.borrow_mut().take();
                    if parent.imp().fingerprint_window.borrow().is_none() {
                        parent
                            .imp()
                            .authorization_queue
                            .borrow_mut()
                            .complete(Instant::now());
                        parent.schedule_authorization();
                    }
                }
            }
            glib::Propagation::Proceed
        });
        self.imp()
            .authorization_window
            .replace(Some(window.clone()));
        window.present();
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use lan_mouse_ipc::DEFAULT_PORT;
    use std::sync::atomic::Ordering;

    #[test]
    #[ignore = "requires a GTK display; run separately"]
    fn actual_authorization_windows_preserve_interaction_drafts_and_session_identity() {
        fn test_fp(value: &str) -> String {
            value
                .bytes()
                .chain(std::iter::repeat(0))
                .take(32)
                .map(|byte| format!("{byte:02x}"))
                .collect::<Vec<_>>()
                .join(":")
        }
        fn advance(window: &Window) {
            let context = glib::MainContext::default();
            let deadline = Instant::now() + std::time::Duration::from_secs(2);
            while window.imp().authorization_next.borrow().is_some() {
                assert!(
                    Instant::now() < deadline,
                    "next authorization idle did not run"
                );
                context.iteration(false);
            }
        }
        fn prompt(window: &Window) -> AuthorizationWindow {
            window
                .imp()
                .authorization_window
                .borrow()
                .as_ref()
                .unwrap()
                .clone()
        }
        fn editor(window: &Window) -> FingerprintWindow {
            window
                .imp()
                .fingerprint_window
                .borrow()
                .as_ref()
                .unwrap()
                .clone()
        }
        adw::init().unwrap();
        gio::resources_register_include!("lan-mouse.gresource").unwrap();
        let app = adw::Application::new(
            Some(&format!("{}.AuthorizationTest", brand::APP_ID)),
            gio::ApplicationFlags::NON_UNIQUE,
        );
        app.register(None::<&gio::Cancellable>).unwrap();
        let (client, current, mut requests) = crate::daemon_client::test_client();
        let window = Window::new(&app, client);
        window.present();
        window.daemon_connected(1);
        window.request_authorization(test_fp("before-sync").as_str());
        assert!(window.imp().authorization_window.borrow().is_none());
        window.set_authorized_keys(HashMap::from([(
            test_fp("before-sync").as_str().into(),
            "already accepted".into(),
        )]));
        window.daemon_synced();
        assert!(window.imp().authorization_window.borrow().is_none());

        window.request_authorization(test_fp("peer-a").as_str());
        let original = prompt(&window);
        assert!(original.imp().message.wraps());
        assert_eq!(
            original.imp().message.wrap_mode(),
            gtk::pango::WrapMode::WordChar
        );
        for _ in 0..1000 {
            window.request_authorization(test_fp("peer-a").as_str());
            window.request_authorization(test_fp("peer-b").as_str());
        }
        assert_eq!(prompt(&window), original);
        assert_eq!(
            original.imp().fingerprint.text(),
            test_fp("peer-a").as_str()
        );
        original.imp().confirm_button.emit_clicked();
        let draft = editor(&window);
        assert!(window.imp().authorization_window.borrow().is_none());
        draft.imp().description.set_text("my peer description");
        window.request_authorization(test_fp("peer-c").as_str());
        window.request_authorization(test_fp("peer-a").as_str());
        assert_eq!(editor(&window), draft);
        assert_eq!(draft.imp().fingerprint.text(), test_fp("peer-a").as_str());
        for _ in 0..64 {
            window.request(FrontendRequest::Create);
        }
        draft.imp().confirm_button.emit_clicked();
        assert_eq!(editor(&window), draft); // A full request queue keeps the draft open.
        assert_eq!(draft.imp().description.text(), "my peer description");
        assert!(window.imp().authorization_next.borrow().is_none());
        while requests.try_recv().is_ok() {}
        draft.imp().confirm_button.emit_clicked();
        assert!(
            matches!(requests.try_recv().unwrap(), (1, FrontendRequest::AuthorizeKey(desc, fp)) if desc == "my peer description" && fp == test_fp("peer-a").as_str())
        );
        assert!(window.imp().fingerprint_window.borrow().is_none());
        advance(&window);
        assert_eq!(
            prompt(&window).imp().fingerprint.text(),
            test_fp("peer-b").as_str()
        );
        window.set_authorized_keys(HashMap::from([
            (test_fp("peer-b").as_str().into(), "b".into()),
            (test_fp("peer-c").as_str().into(), "c".into()),
        ]));
        advance(&window);
        assert!(window.imp().authorization_window.borrow().is_none());

        window.open_fingerprint_dialog(None);
        let manual = editor(&window);
        manual.imp().description.set_text("manual description");
        for invalid in ["", "bad", &"A".repeat(63), &"gg".repeat(32)] {
            manual.imp().fingerprint.set_text(invalid);
            manual.imp().confirm_button.emit_clicked();
            assert_eq!(editor(&window), manual);
            assert!(manual.imp().validation_error.is_visible());
            assert!(manual.imp().fingerprint.has_css_class("error"));
            let context = glib::MainContext::default();
            let deadline = Instant::now() + std::time::Duration::from_secs(1);
            while manual.imp().validation_error.height() == 0 || !manual.is_mapped() {
                assert!(
                    Instant::now() < deadline,
                    "validation error was not laid out"
                );
                context.iteration(false);
            }
            let bounds = manual
                .imp()
                .validation_error
                .compute_bounds(&manual)
                .unwrap();
            assert!(bounds.width() > 0.0 && bounds.height() > 0.0);
            assert!(bounds.y() >= 0.0 && bounds.y() + bounds.height() <= manual.height() as f32);
            assert_eq!(manual.imp().description.text(), "manual description");
            assert!(requests.try_recv().is_err());
        }
        manual
            .imp()
            .fingerprint
            .set_text(&test_fp("manual-key").replace(':', "").to_uppercase());
        assert!(!manual.imp().validation_error.is_visible());
        window.request_authorization(test_fp("peer-d").as_str());
        assert_eq!(editor(&window), manual);
        assert!(window.imp().authorization_window.borrow().is_none());
        manual.imp().confirm_button.emit_clicked();
        assert!(
            matches!(requests.try_recv().unwrap(), (1, FrontendRequest::AuthorizeKey(desc, fp)) if desc == "manual description" && fp == test_fp("manual-key").as_str())
        );
        advance(&window);
        prompt(&window).imp().cancel_button.emit_clicked();
        advance(&window);
        for _ in 0..1000 {
            window.request_authorization(test_fp("peer-d").as_str());
        }
        assert!(window.imp().authorization_window.borrow().is_none());
        window.request_authorization(test_fp("peer-e").as_str());
        window.request_authorization(test_fp("peer-f").as_str());
        prompt(&window).close(); // Window-manager close also advances the queue.
        advance(&window);
        let stale_prompt = prompt(&window);
        assert_eq!(
            stale_prompt.imp().fingerprint.text(),
            test_fp("peer-f").as_str()
        );
        stale_prompt.imp().confirm_button.emit_clicked();
        let stale_editor = editor(&window);
        window.request_authorization(test_fp("peer-g").as_str());
        current.store(0, Ordering::Release);
        window.daemon_disconnected("fixture EOF");
        assert!(window.imp().authorization_window.borrow().is_none());
        assert!(window.imp().fingerprint_window.borrow().is_none());
        assert!(!stale_editor.is_visible());
        assert!(window.imp().authorization_next.borrow().is_none());
        stale_editor.imp().confirm_button.emit_clicked();
        stale_prompt.imp().confirm_button.emit_clicked();
        assert!(requests.try_recv().is_err());
        current.store(2, Ordering::Release);
        window.daemon_connected(2);
        window.request_authorization(test_fp("peer-d").as_str()); // Previous dismissal belongs to the old session.
        assert!(window.imp().authorization_window.borrow().is_none());
        window.daemon_synced();
        assert_eq!(
            prompt(&window).imp().fingerprint.text(),
            test_fp("peer-d").as_str()
        );
        window.request_authorization(test_fp("never-replay").as_str());
        prompt(&window).close();
        assert!(window.imp().authorization_next.borrow().is_some());
        current.store(0, Ordering::Release);
        window.daemon_disconnected("before pending idle");
        assert!(window.imp().authorization_next.borrow().is_none());
        current.store(3, Ordering::Release);
        window.daemon_connected(3);
        window.daemon_synced();
        assert!(window.imp().authorization_window.borrow().is_none());
        window.set_authorized_keys(HashMap::new());
        let weak = window.downgrade();
        window.stop_daemon_client();
        window.close();
        drop(window);
        assert!(
            weak.upgrade().is_none(),
            "authorization callbacks must not retain the parent window"
        );
    }

    #[test]
    #[ignore = "requires a GTK display; run separately"]
    fn actual_client_details_track_handle_and_close_with_client() {
        adw::init().unwrap();
        gio::resources_register_include!("lan-mouse.gresource").unwrap();
        let app = adw::Application::new(
            Some(&format!("{}.ClientDetailsTest", brand::APP_ID)),
            gio::ApplicationFlags::NON_UNIQUE,
        );
        app.register(None::<&gio::Cancellable>).unwrap();
        let (client, _current, _requests) = crate::daemon_client::test_client();
        let window = Window::new(&app, client);
        window.present();
        window.new_client(
            7,
            ClientConfig {
                hostname: Some("details.local".into()),
                ..Default::default()
            },
            Default::default(),
        );
        window.reveal_client(7);
        assert!(window.imp().client_details.borrow().contains_key(&7));
        let (detail, row) = window
            .imp()
            .client_details
            .borrow()
            .get(&7)
            .unwrap()
            .clone();
        assert_eq!(detail.title().as_deref(), Some("details.local"));
        assert_eq!(row.client_handle(), Some(7));
        assert!(row.is_expanded());
        detail.close();
        assert!(!window.imp().client_details.borrow().contains_key(&7));

        window.reveal_client(7);
        assert!(window.imp().client_details.borrow().contains_key(&7));
        window.delete_client(7);
        assert!(!window.imp().client_details.borrow().contains_key(&7));
        window.stop_daemon_client();
        window.close();
    }

    #[test]
    #[ignore = "requires a GTK display; run separately"]
    fn actual_window_retains_visibility_clears_stale_state_and_waits_for_sync() {
        adw::init().unwrap();
        gio::resources_register_include!("lan-mouse.gresource").unwrap();
        let app = adw::Application::new(
            Some(&format!("{}.RecoveryTest", brand::APP_ID)),
            gio::ApplicationFlags::NON_UNIQUE,
        );
        app.register(None::<&gio::Cancellable>).unwrap();
        let (client, current, mut requests) = crate::daemon_client::test_client();
        let window = Window::new(&app, client);
        window.present();
        window.daemon_connected(1);
        assert!(!window.imp().service_controls.is_sensitive());
        assert!(window.imp().connection_row.is_visible());
        window.new_client(
            7,
            ClientConfig {
                hostname: Some("old.local".into()),
                ..Default::default()
            },
            ClientState {
                alive: true,
                ..Default::default()
            },
        );
        window.set_capture(true);
        window.set_emulation(true);
        window.update_settings(SettingsValues {
            clipboard_enabled: true,
            mouse_sensitivity: 1.0,
            port: DEFAULT_PORT,
            ..Default::default()
        });
        window.daemon_synced();
        window.open_settings();
        window.update_clipboard_progress(true, 1, 2);
        assert!(window.imp().transfer_revealer.reveals_child());
        assert!(window.imp().service_controls.is_sensitive());
        assert_eq!(window.clients().n_items(), 1);

        current.store(0, Ordering::Release);
        window.daemon_disconnected("fixture EOF");
        assert!(window.is_visible());
        assert_eq!(window.clients().n_items(), 0);
        assert!(!window.imp().capture_active.get());
        assert!(!window.imp().emulation_active.get());
        assert!(!window.imp().transfer_revealer.reveals_child());
        assert!(window.imp().connection_row.is_visible());
        assert!(!window.imp().service_controls.is_sensitive());
        assert!(
            !window
                .imp()
                .settings_window
                .borrow()
                .as_ref()
                .unwrap()
                .imp()
                .clipboard_switch
                .is_sensitive()
        );

        current.store(2, Ordering::Release);
        window.daemon_connected(2);
        assert!(!window.imp().service_controls.is_sensitive());
        window.new_client(
            7,
            ClientConfig {
                hostname: Some("fresh.local".into()),
                ..Default::default()
            },
            Default::default(),
        );
        window.update_settings(SettingsValues {
            software_cursor: true,
            shortcut_inhibit_missing: false,
            clipboard_enabled: false,
            invert_scroll: true,
            mouse_sensitivity: 0.5,
            download_dir: "/downloads".into(),
            port: 4321,
            language: "zh_CN".into(),
            key_repeat_delay: 500,
            key_repeat_interval: 30,
            notification_mode: "app".into(),
        });
        window.daemon_synced();
        assert!(window.is_visible());
        assert!(window.imp().service_controls.is_sensitive());
        assert!(!window.imp().connection_row.is_visible());
        assert_eq!(window.clients().n_items(), 1);
        assert_eq!(
            window
                .client_by_idx(0)
                .unwrap()
                .get_data()
                .hostname
                .as_deref(),
            Some("fresh.local")
        );
        {
            let settings = window.imp().settings.borrow();
            assert!(!settings.clipboard_enabled);
            assert!(settings.invert_scroll);
            assert!(settings.software_cursor);
            assert_eq!(settings.mouse_sensitivity, 0.5);
            assert_eq!(settings.download_dir, "/downloads");
            assert_eq!(settings.port, 4321);
            assert_eq!(settings.language, "zh_CN");
            assert_eq!(settings.key_repeat_delay, 500);
            assert_eq!(settings.key_repeat_interval, 30);
            assert_eq!(settings.notification_mode, "app");
        }
        assert!(
            window
                .imp()
                .settings_window
                .borrow()
                .as_ref()
                .unwrap()
                .imp()
                .clipboard_switch
                .is_sensitive()
        );
        while requests.try_recv().is_ok() {}
        for _ in 0..64 {
            window.request(FrontendRequest::Create);
        }
        let row = window.row_for_handle(7).unwrap();
        row.imp().hostname.set_text("retry.local");
        row.flush_pending_edits(); // full queue rejects this submission
        assert_eq!(row.imp().hostname.text(), "retry.local");
        while requests.try_recv().is_ok() {}
        row.flush_pending_edits(); // retry once capacity is available
        assert!(
            matches!(requests.try_recv().unwrap(), (2, FrontendRequest::UpdateHostname(7, Some(host))) if host == "retry.local")
        );
        window.stop_daemon_client();
        window.close();
    }
}
