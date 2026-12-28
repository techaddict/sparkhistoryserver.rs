//! Copies that take no memory until something changes.
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// Shared by the state and its copy for a save, until the state changes it.
#[derive(Default)]
pub struct Lazy<T>(Arc<T>);

impl<T: Clone> Lazy<T> {
    pub fn take(self) -> T {
        Arc::unwrap_or_clone(self.0)
    }
}

impl<T> From<T> for Lazy<T> {
    fn from(value: T) -> Self {
        Self(Arc::new(value))
    }
}

impl<T> Clone for Lazy<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Deref for Lazy<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> DerefMut for Lazy<T> {
    fn deref_mut(&mut self) -> &mut T {
        Arc::make_mut(&mut self.0)
    }
}
