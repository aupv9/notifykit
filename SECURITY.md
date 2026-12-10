# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately, not in public issues or pull
requests: use **Security → Report a vulnerability** on this repository
(GitHub private vulnerability reporting). Include what an attacker can do,
the version or commit, and the steps or a test that shows it.

You will get an acknowledgement within a few working days, and a fix or a
plan once the report is confirmed. Please give us reasonable time to
release a fix before disclosing the issue.

## Supported versions

NotifyKit is pre-1.0. Security fixes go into the latest release (currently
the 0.1 series) and the `main` branch.

## Security model

What NotifyKit protects, so you can tell a vulnerability from a
configuration choice:

* **Authentication.** In `auth.mode = jwt`, every stream, inbox and publish
  needs a valid token: signature by a trusted key, an algorithm from an
  allow-list, `exp`/`nbf`, and a present and correct `aud` and `iss`.
  `auth.mode = dev` trusts the client's claimed identity by design; the
  server refuses to run it on a non-loopback address unless
  `auth.allow_insecure_dev` is set.
* **Tenant isolation.** A user reads only their own stream and inbox. A
  publishing token is limited to the tenant in its claims unless it carries
  the explicit any-tenant scope, and a token without a tenant claim
  publishes nowhere.
* **Outbound requests.** A publisher cannot make the server call an
  arbitrary URL. Operator webhooks come from configuration; tenant webhooks
  must be public `https://` URLs, checked when registered, on every send,
  and again at connect time against DNS rebinding.
* **Browsers.** CORS is closed until origins are listed, and WebSocket
  handshakes from other origins are refused, so a page can't read a
  cookie-authenticated user's notifications.
* **Secrets.** Database URLs, keys and webhook secrets are redacted from
  logs and the startup configuration dump; tokens never reach request logs.
* **Container.** The image is distroless and runs as non-root; the Helm
  chart adds a read-only root filesystem, no capabilities and the
  `RuntimeDefault` seccomp profile.

Known limits, documented rather than vulnerabilities:

* There is no built-in rate limiting or per-tenant quota. Limit request
  rates and connections per client at your ingress or gateway.
* Tokens passed as `?access_token=` (for browsers' `EventSource`) can end up
  in proxy logs and browser history; keep them short-lived.
* Ephemeral notifications are best effort by design: a client that is
  not connected when one is sent never receives it.
