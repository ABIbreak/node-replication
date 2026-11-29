// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

// AI: A slice that is either owned by this process or lives at a fixed offset
// AI: from the `Slots` value itself, so that a structure placed in memory
// AI: shared between processes (mapped at different addresses) can find it.

use alloc::boxed::Box;
use core::ops::Deref;

pub struct Slots<E> {
    owned: Option<Box<[E]>>,
    off: isize,
    len: usize,
}

impl<E> Slots<E> {
    pub(crate) fn owned(b: Box<[E]>) -> Self {
        let len = b.len();
        Slots {
            owned: Some(b),
            off: 0,
            len,
        }
    }

    pub(crate) const fn empty() -> Self {
        Slots {
            owned: None,
            off: 0,
            len: 0,
        }
    }

    /// AI: Writes a `Slots` at `at` that refers to `len` elements at `base`.
    ///
    /// # Safety
    /// `at` must be valid for writes, and the value written there must never
    /// move relative to `base`.
    pub(crate) unsafe fn place(at: *mut Self, base: *mut E, len: usize) {
        let off = (base as isize).wrapping_sub(at as isize);
        unsafe {
            at.write(Slots {
                owned: None,
                off,
                len,
            })
        };
    }
}

impl<E> Deref for Slots<E> {
    type Target = [E];

    fn deref(&self) -> &[E] {
        match &self.owned {
            Some(b) => b,
            None if self.len == 0 => &[],
            None => unsafe {
                let me = self as *const Self as *const u8;
                core::slice::from_raw_parts(
                    me.offset(self.off) as *const E,
                    self.len,
                )
            },
        }
    }
}
