# Security Policy

## Supported Versions

During the `0.x` series, security fixes are applied to the latest minor release:

| Version | Supported |
|---|---|
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** open a public GitHub Issue for security vulnerabilities.

Instead, report vulnerabilities privately via one of the following channels:

1. **GitHub Private Vulnerability Reporting:** use the *Security → Report a vulnerability* button on the [repository](https://github.com/scitia/nemus/security).
2. **Email:** send details (reproduction steps, affected version, and potential impact) to `kacper.milosz.lizewski@gmail.com`.

You can expect an initial acknowledgement within **72 hours**, followed by a remediation timeline once the issue is confirmed.

## Security Defaults in `nemus.fastapi`

- Diagnostic Process Forest endpoints (`/_nemus/*`) are **disabled by default** (`expose_introspection=False`). If enabled in production, always attach authentication via `introspection_dependencies=(Depends(...),)`.
- Internal exception details in HTTP `500` / `504` responses are **hidden by default** (`expose_error_details=False`) to avoid leaking database errors, URLs, or internal node names.
