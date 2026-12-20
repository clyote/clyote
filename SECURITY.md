# Security policy

## Reporting a vulnerability

Do not report a suspected vulnerability in a public issue, pull request or discussion.

Report it privately through GitHub private vulnerability reporting for [`clyote/clyote-cli`](https://github.com/clyote/clyote-cli): open the repository's **Security** tab and choose **Report a vulnerability**. It is the only private channel: the project publishes no email address for security reports. If the button is missing, private reporting is not switched on for the repository yet; open a public issue that asks for a private channel and says nothing about the problem.

Include:

- The commit or version, and the crate, manifest or script affected.
- Steps that reproduce the problem.
- The impact you expect.

Remove real credentials, tokens and customer data from your report. Use placeholders instead.

Clyote has one maintainer ([GOVERNANCE.md](GOVERNANCE.md)). Reports are handled on a best-effort basis: the maintainer answers in the report, works on a fix privately in the report's advisory, and publishes the advisory with the fixed release. Please keep the details private until then.

## Supported versions

Only the latest release is supported. A fix ships in a new release; older releases do not get backports. The first release of this repository is v0.2.0, and the versions before it, published under a former product name from another repository, are not supported.

## Scope

Report these areas:

- Secret handling: a secret reaches a log, an error message, a run record or an output, or is read from a place it should not be.
- SSRF and egress: a request reaches a host, address or redirect target that the configuration does not allow.
- Template evaluation: a manifest template or expression runs code, reads files or reaches beyond its inputs.
- Authentication of the services: `clyote serve`, `clyote-transform serve` or the MCP server (`clyote-mcp`, started also as `clyote mcp`) accepts a caller, a path or a tool call that its token, its working directory or its allow-lists should refuse.
- Supply chain: a dependency, build script, container base image or published container image is compromised, or the locked build differs from what was reviewed.

Out of scope:

- A weakness in a third-party service or API that a manifest reads, or in the destination you write to. Report it to its owner.
- A manifest you wrote or installed yourself that does what it says, such as a request to a host it names. Egress rules, not the manifest, are the control: see [egress](docs/operations/egress.md).
- Reports that need access you already have, such as the contents of a file your own account can read, or a denial of service by a pipeline you configured with unlimited resources.
- A finding in a release that is no longer supported, unless it still reproduces on the latest one.

## Operating the serve token, TLS and post-quantum posture

`clyote serve` and `clyote-transform serve` check a shared token on every route except `GET /healthz` and `GET /readyz` of `clyote serve`. The token is at least 32 bytes of printable ASCII with no space or newline. Generate it with `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline: the service refuses at start-up a token that is shorter than 32 bytes or holds a space, newline, control byte or non-ASCII character. That minimum bounds the length of a token, not its randomness, so a long guessable value passes. Keep the token in a secret manager. A Pipeline cannot read it through a secret given as `env:`, in its `source` or its `destination` block. How each caller sends it is in [Cloud Run scheduling](docs/operations/cloud-run-scheduling.md#who-sends-what).

`clyote serve` and `clyote-transform serve` speak plain HTTP and rely on the platform in front of them for TLS.

**Request signing.** A source manifest may sign its requests (`auth.type: sigv4` or `hmac`). A signature covers only what the manifest declares: SigV4 signs the host, the content type, the `x-amz-` headers and the body; an HMAC signs the `string_to_sign` text, so a request part that the text does not read (a header, the query, the body) is not protected by the signature. Declare every part the API verifies. The signing secret is read from its secret reference at each send and is never logged.

**Post-quantum posture.** Outbound TLS from `clyote`, `clyote-ops`, `clyote-transform` and `clyote-enrich` uses rustls with the aws-lc-rs provider, and offers the hybrid X25519MLKEM768 key exchange first. Whether a recorded session is protected depends on the peer negotiating that group. Certificate signatures and token signatures are classical, and the peer chooses them: Google for its credentials, and Sigstore for release signatures. Digests and symmetric secrets need no migration.
