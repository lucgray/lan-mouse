use std::collections::HashMap;

/// One virtual keyboard. Several physical keys can drive the same XKB bit.
#[derive(Debug, Default)]
pub(crate) struct ModState {
    held: HashMap<u32, u32>,
    pub pressed: u32,
    pub latched: u32,
    pub locked: u32,
    pub group: u32,
}

impl ModState {
    pub fn new(locked: u32) -> Self {
        Self {
            locked,
            ..Self::default()
        }
    }

    pub fn sync(&mut self, depressed: u32, latched: u32, locked: u32, group: u32) {
        self.pressed = depressed;
        self.latched = latched;
        self.locked = locked;
        self.group = group;
    }

    pub fn update_by_key_event(
        &mut self,
        pressed_map: &HashMap<u32, u32>,
        locked_map: &HashMap<u32, u32>,
        key: u32,
        state: u8,
    ) -> bool {
        let pressed = pressed_map.get(&key).copied().unwrap_or(0);
        let locked = locked_map.get(&key).copied().unwrap_or(0);
        if pressed == 0 && locked == 0 {
            return false;
        }
        let before = (self.pressed, self.locked);
        if state == 1 {
            self.pressed |= pressed;
            if self.held.insert(key, pressed).is_none() {
                self.locked ^= locked;
            }
        } else {
            self.held.remove(&key);
            // Only change bits this key owns. Preserve snapshot-only modifiers.
            let shared = self.held.values().fold(0, |mask, bits| mask | bits);
            self.pressed &= !pressed | shared;
        }
        (self.pressed, self.locked) != before
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use input_event::scancode::Linux::*;

    #[test]
    fn releasing_one_side_preserves_the_other_and_snapshot_state() {
        for (left, right, mask) in [
            (KeyLeftCtrl, KeyRightCtrl, 4),
            (KeyLeftShift, KeyRightShift, 1),
            (KeyLeftAlt, KeyRightalt, 8),
            (KeyLeftMeta, KeyRightmeta, 64),
        ] {
            let keys = HashMap::from([(left as u32, mask), (right as u32, mask)]);
            let locks = HashMap::new();
            let mut mods = ModState::new(0);
            mods.sync(128, 2, 16, 1);
            for k in [left, right] {
                mods.update_by_key_event(&keys, &locks, k as u32, 1);
            }
            assert!(!mods.update_by_key_event(&keys, &locks, left as u32, 0));
            assert_eq!(mods.pressed, 128 | mask);
            assert!(mods.update_by_key_event(&keys, &locks, right as u32, 0));
            assert_eq!(
                (mods.pressed, mods.latched, mods.locked, mods.group),
                (128, 2, 16, 1)
            );
        }
    }

    #[test]
    fn layout_specific_altgr_and_repeating_caps_lock_are_independent() {
        let caps = KeyCapsLock as u32;
        let altgr = KeyRightalt as u32;
        let keys = HashMap::from([(altgr, 128), (caps, 2)]);
        let locks = HashMap::from([(caps, 2)]);
        let mut mods = ModState::new(16);
        for (k, state) in [(altgr, 1), (caps, 1), (caps, 1), (caps, 0)] {
            mods.update_by_key_event(&keys, &locks, k, state);
        }
        assert_eq!((mods.pressed, mods.locked), (128, 18));
        mods.update_by_key_event(&keys, &locks, altgr, 0);
        assert_eq!(mods.pressed, 0);
        mods.sync(0, 0, 0, 0);
        assert_eq!(mods.locked, 0);
    }
}
