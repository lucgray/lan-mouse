mod imp;

use glib::Object;
use gtk::{gio, glib, prelude::ObjectExt, subclass::prelude::ObjectSubclassIsExt};

glib::wrapper! {
    pub struct FingerprintWindow(ObjectSubclass<imp::FingerprintWindow>)
    @extends adw::Window, gtk::Window, gtk::Widget,
    @implements gio::ActionGroup, gio::ActionMap, gtk::Accessible, gtk::Buildable,
                gtk::ConstraintTarget, gtk::Native, gtk::Root, gtk::ShortcutManager;
}

impl FingerprintWindow {
    pub(crate) fn new(fingerprint: Option<String>) -> Self {
        let window: Self = Object::builder().build();
        if let Some(fp) = fingerprint {
            window.imp().fingerprint.set_property("text", fp);
            window.imp().fingerprint.set_property("editable", false);
        }
        window
    }
}

#[cfg(test)]
mod tests {
    use super::FingerprintWindow;
    use crate::authorization_window::AuthorizationWindow;
    use gtk::{gio, prelude::GtkWindowExt};

    #[test]
    #[ignore = "requires a GTK display; run separately"]
    fn actual_modal_templates_build_on_the_host_runtime() {
        adw::init().unwrap();
        gio::resources_register_include!("lan-mouse.gresource").unwrap();
        let fingerprint = FingerprintWindow::new(None);
        fingerprint.close();
        let authorization = AuthorizationWindow::new(
            "aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99:aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99",
        );
        authorization.close();
    }
}
