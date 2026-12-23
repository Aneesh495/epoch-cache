use std::collections::HashMap;

type Suffixes<T> = HashMap<Box<[u8]>, T>;

const PREFIX_BYTES: usize = 8;

/// Groups keys with the same leading bytes. Both levels use exact byte equality.
pub(crate) struct Directory<T> {
    blocks: HashMap<Box<[u8]>, Suffixes<T>>,
}

impl<T> Default for Directory<T> {
    fn default() -> Self {
        Self {
            blocks: HashMap::new(),
        }
    }
}

fn parts(key: &str) -> (&[u8], &[u8]) {
    key.as_bytes().split_at(key.len().min(PREFIX_BYTES))
}

impl<T> Directory<T> {
    pub fn get(&self, key: &str) -> Option<&T> {
        let (prefix, suffix) = parts(key);
        self.blocks.get(prefix)?.get(suffix)
    }

    pub fn insert(&mut self, key: &str, value: T) {
        let (prefix, suffix) = parts(key);
        if let Some(block) = self.blocks.get_mut(prefix) {
            block.insert(suffix.into(), value);
        } else {
            self.blocks
                .insert(prefix.into(), HashMap::from([(suffix.into(), value)]));
        }
    }

    pub fn remove(&mut self, key: &str) {
        let (prefix, suffix) = parts(key);
        if let Some(block) = self.blocks.get_mut(prefix) {
            block.remove(suffix);
            if block.is_empty() {
                self.blocks.remove(prefix);
            }
        }
    }
}
