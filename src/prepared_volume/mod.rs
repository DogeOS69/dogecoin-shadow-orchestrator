//! The prepared-volume backend (Kubernetes pod on a volume restored from an EBS snapshot).

pub(crate) mod forward;
pub(crate) mod provisioner;
pub(crate) mod runtime;
pub(crate) mod setup;
