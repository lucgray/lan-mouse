mod draft;
mod imp;

use adw::prelude::*;
use adw::subclass::prelude::*;
use gtk::glib::{self, Object};

use lan_mouse_ipc::{DEFAULT_PORT, Position};

use super::ClientObject;

glib::wrapper! {
    pub struct ClientRow(ObjectSubclass<imp::ClientRow>)
    @extends gtk::ListBoxRow, gtk::Widget, adw::PreferencesRow, adw::ExpanderRow,
    @implements gtk::Accessible, gtk::Actionable, gtk::Buildable, gtk::ConstraintTarget;
}

impl ClientRow {
    pub fn new(client_object: &ClientObject) -> Self {
        let client_row: Self = Object::builder().build();
        client_row
            .imp()
            .client_object
            .borrow_mut()
            .replace(client_object.clone());
        client_row
    }

    pub fn bind(&self, client_object: &ClientObject) {
        let mut bindings = self.imp().bindings.borrow_mut();

        // bind client active to switch state
        let active_binding = client_object
            .bind_property("active", &self.imp().enable_switch.get(), "state")
            .sync_create()
            .build();

        // bind client active to switch position
        let switch_position_binding = client_object
            .bind_property("active", &self.imp().enable_switch.get(), "active")
            .sync_create()
            .build();

        // bind hostname to hostname edit field
        let hostname_binding = client_object
            .bind_property("hostname", &self.imp().hostname.get(), "text")
            .transform_to(|_, v: Option<String>| {
                if let Some(hostname) = v {
                    Some(hostname)
                } else {
                    Some("".to_string())
                }
            })
            .sync_create()
            .build();

        // bind hostname to title
        let title_binding = client_object
            .bind_property("hostname", self, "title")
            .transform_to(|_, v: Option<String>| v.or(Some(crate::i18n::gettext("Unnamed device"))))
            .sync_create()
            .build();

        // bind port to port edit field
        let port_binding = client_object
            .bind_property("port", &self.imp().port.get(), "text")
            .transform_to(|_, v: u32| {
                if v == DEFAULT_PORT as u32 {
                    Some("".to_string())
                } else {
                    Some(v.to_string())
                }
            })
            .sync_create()
            .build();

        // bind port to subtitle
        let subtitle_binding = client_object
            .bind_property("port", self, "subtitle")
            .sync_create()
            .build();

        // bind position to selected position
        let position_binding = client_object
            .bind_property("position", &self.imp().position.get(), "selected")
            .transform_to(|_, v: String| match v.as_str() {
                "right" => Some(1u32),
                "top" => Some(2u32),
                "bottom" => Some(3u32),
                _ => Some(0u32),
            })
            .sync_create()
            .build();

        // bind resolving status to spinner visibility
        let resolve_binding = client_object
            .bind_property(
                "resolving",
                &self.imp().dns_loading_indicator.get(),
                "spinning",
            )
            .sync_create()
            .build();

        // bind ips to tooltip-text
        let ip_binding = client_object
            .bind_property("ips", &self.imp().dns_button.get(), "tooltip-text")
            .transform_to(|_, ips: Vec<String>| {
                if ips.is_empty() {
                    Some("no ip addresses associated with this client".into())
                } else {
                    Some(ips.join("\n"))
                }
            })
            .sync_create()
            .build();

        bindings.push(active_binding);
        bindings.push(switch_position_binding);
        bindings.push(hostname_binding);
        bindings.push(title_binding);
        bindings.push(port_binding);
        bindings.push(subtitle_binding);
        bindings.push(position_binding);
        bindings.push(resolve_binding);
        bindings.push(ip_binding);

        // Render the initial collapsed subtitle from whatever
        // peer_commit the ClientObject was created with. Subsequent
        // changes are pushed by `Window::update_client_state` calling
        // `refresh_version_status` after writing the new property.
        self.refresh_version_status();
    }

    pub(crate) fn client_handle(&self) -> Option<lan_mouse_ipc::ClientHandle> {
        self.imp()
            .client_object
            .borrow()
            .as_ref()
            .map(|client| client.handle())
    }

    pub(crate) fn reject_edit_submission(&self, hostname: bool) {
        self.imp().reject_edit_submission(hostname);
    }

    pub fn flush_pending_edits(&self) {
        self.imp().flush_hostname();
        self.imp().flush_port();
    }

    pub fn unbind(&self) {
        self.imp().cancel_pending_edits();
        for binding in self.imp().bindings.borrow_mut().drain(..) {
            binding.unbind();
        }
    }

    pub fn set_active(&self, active: bool) {
        self.imp().set_active(active);
    }

    pub fn set_hostname(&self, hostname: Option<String>) {
        self.imp().set_hostname(hostname);
    }

    pub fn set_port(&self, port: u16) {
        self.imp().set_port(port);
    }

    pub fn set_position(&self, pos: Position) {
        self.imp().set_pos(pos);
    }

    pub fn set_dns_state(&self, resolved: bool) {
        self.imp().set_dns_state(resolved);
    }

    /// Recompute the collapsed subtitle (Pango markup) based on the
    /// current `peer-commit` property and the local build's commit.
    /// Soft-warn semantics: a missing or mismatched peer commit
    /// surfaces as orange text but never blocks traffic. Called by
    /// the window after `update_client_state` writes the new
    /// `peer-commit`. The dns-status icon is left to its existing
    /// `set_dns_state` handler so the two indicators don't fight
    /// for the same CSS class.
    pub fn refresh_version_status(&self) {
        let peer: Option<String> = self
            .imp()
            .client_object
            .borrow()
            .as_ref()
            .and_then(|co| co.property::<Option<String>>("peer-commit"));
        let local = crate::local_commit_str();
        let markup = match peer.as_deref() {
            None => format!("Peer version: unknown · Ours: {local}"),
            Some(p) if p == local.as_str() => {
                format!("Peer version: {p} · matched")
            }
            Some(p) => {
                format!("Peer version: {p} · Ours: {local}")
            }
        };
        self.remove_css_class("peer-mismatch");
        self.remove_css_class("peer-match");
        self.remove_css_class("peer-unknown");
        match peer.as_deref() {
            Some(p) if p == local.as_str() => self.add_css_class("peer-match"),
            Some(_) => self.add_css_class("peer-mismatch"),
            None => self.add_css_class("peer-unknown"),
        };
        self.set_subtitle(&markup);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        rc::Rc,
        time::{Duration, Instant},
    };

    fn dispatch_for(duration: Duration) {
        let context = glib::MainContext::default();
        let until = Instant::now() + duration;
        while Instant::now() < until {
            while context.pending() {
                context.iteration(false);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        while context.pending() {
            context.iteration(false);
        }
    }

    #[test]
    #[ignore = "requires a GTK display; run separately"]
    fn actual_row_debounces_protects_drafts_and_cancels_removed_rows() {
        adw::init().unwrap();
        gtk::gio::resources_register_include!("lan-mouse.gresource").unwrap();
        let client = ClientObject::new(
            1,
            lan_mouse_ipc::ClientConfig {
                hostname: Some("old.local".into()),
                ..Default::default()
            },
            Default::default(),
        );
        let row = ClientRow::new(&client);
        row.bind(&client);
        let requests = Rc::new(RefCell::new(Vec::<String>::new()));
        let received = requests.clone();
        row.connect_local("request-hostname-change", false, move |values| {
            received.borrow_mut().push(values[1].get().unwrap());
            None
        });
        for text in ["n", "new", "new.local"] {
            row.imp().hostname.set_text(text);
        }
        row.set_hostname(Some("old.local".into()));
        assert_eq!(row.imp().hostname.text(), "new.local");
        dispatch_for(Duration::from_millis(100));
        assert!(requests.borrow().is_empty());
        dispatch_for(Duration::from_millis(350));
        assert_eq!(&*requests.borrow(), &["new.local"]);
        row.set_hostname(Some("old.local".into()));
        assert_eq!(row.imp().hostname.text(), "new.local");
        row.set_hostname(Some("new.local".into()));
        assert_eq!(client.get_data().hostname.as_deref(), Some("new.local"));
        row.imp().hostname.set_text("immediate.local");
        row.imp().hostname.emit_by_name::<()>("activate", &[]);
        assert_eq!(requests.borrow().last().unwrap(), "immediate.local");
        row.imp().port.set_text("invalid");
        row.set_port(1234);
        assert_eq!(row.imp().port.text(), "invalid");
        assert!(row.imp().port.has_css_class("error"));
        row.imp().hostname.set_text("close.local");
        row.flush_pending_edits();
        assert_eq!(requests.borrow().last().unwrap(), "close.local");
        row.imp().hostname.set_text("deleted.local");
        row.unbind();
        dispatch_for(Duration::from_millis(450));
        assert_eq!(requests.borrow().len(), 3);
    }
}
