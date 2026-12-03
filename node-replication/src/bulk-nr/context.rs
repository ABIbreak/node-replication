// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use crate::context::MAX_PENDING_OPS;

pub(crate) type Context<T, R> = crate::context::Context<T, R, ()>;
