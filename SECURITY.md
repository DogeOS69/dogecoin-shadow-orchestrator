# Security

Report suspected vulnerabilities privately to a repository maintainer through an
existing trusted contact channel and arrange a private report before sending
sensitive details. If GitHub's Security tab offers **Report a vulnerability**, use
that private form. Do not disclose vulnerabilities, credentials, or infrastructure
identifiers in public issues. Include the affected revision, configuration,
impact, and a minimal description; redact keys and private endpoints.

This is a trusted testing service. Shadow forks deliberately bypass signature
validation and use trivial mining. Keep the API behind network access controls
and a TLS-terminating proxy. Set a strong API key, protect source RPC and direct
instance RPC, and restrict who can create, mine, send, or delete forks. API
responses contain instance credentials; treat them as sensitive. The proxy's
method allowlist does not protect direct node RPC. Query-key authentication is a
temporary compatibility option, disabled by default: migrate to Basic auth
(password = API key), disable `ALLOW_QUERY_API_KEY`, and keep credentials and
query strings out of access logs.
CORS is off by default and is not an authentication boundary.

Prepared-volume deployments require a dedicated namespace **and a dedicated
cluster**. RBAC permits only the verbs used by the adapter, but dynamically named
PVs and VolumeAttachments require cluster-wide access; Kubernetes RBAC cannot
restrict these rights by resource label. `pods/exec` covers all pods in the chosen
namespace. Do not colocate unrelated workloads there. Give cloud credentials only
the EC2/EBS operations needed for reviewed snapshots and tagged volumes; isolate
the account and restrict network access to metadata/credential endpoints.

Offline preparation/verification helpers use digest-pinned images, non-root IDs,
read-only source mounts, no service-account token, and dropped capabilities. The
per-fork provisioning runtime still runs as root on its dedicated restored volume
and carries its RPC password in the Pod command/config. Namespace isolation and
RBAC access to Pod specs therefore remain part of the credential boundary. Never
use source wallets containing real funds or reuse these credentials elsewhere.
Persisted instance files and audit records need the same access protection as the
service itself. Review/delete tagged cloud resources after interrupted cleanup.
