# JobStream Resend executor example

This separately buildable example adds one application-owned Job type, `email.send`, to JobStream through its Java `ServiceLoader` plugin contract. The plugin sends a single email through Resend's REST API. It is not part of the JobStream core and adds no Resend dependency to the root project.

## Responsibility boundary

JobStream persists the Job, queues it, claims it for a Worker, applies retry policy, and records the result. This plugin validates the email payload, loads its own Resend credentials, sends one HTTP request, and reports success or failure through `ExecutionResult`. The sender address and API key are plugin configuration, never Job payload fields.

The payload is:

| Field | Required | Meaning |
| --- | --- | --- |
| `to` | Yes | One recipient email address. |
| `subject` | Yes | Email subject. |
| `text` | Conditional | Plain-text content. |
| `html` | Conditional | HTML content. |

At least one of `text` or `html` must be non-empty. Both may be supplied. `from` always comes from `RESEND_FROM`.

The interactive wizard discovers the provider metadata and prompts for the four fields. It then asks for queue, priority, optional delay, and explicit submission confirmation. The worker sends only after the submitted Job is claimed.

## Prerequisites

- Java 21 and Maven 3.9 or later.
- A built JobStream checkout and Redis configured for JobStream.
- A Resend account and a sending API key.
- For production sender addresses, a domain verified in Resend. Resend's shared `onboarding@resend.dev` sender is for initial testing and is restricted by Resend's account rules.

Resend requires an owned, verified sender domain for normal sending. See [Resend verified domains](https://resend.com/docs/dashboard/domains/introduction) and the [Send Email API](https://resend.com/docs/api-reference/emails/send-email).

## Configure Resend

The tracked `.env.example` contains placeholders. The local `.env` is ignored by Git and is also created with placeholders for convenience. Open it locally:

```powershell
Set-Location C:\path\to\JobStream\examples\jobstream-resend
notepad .env
```

Set:

```dotenv
RESEND_API_KEY=your_sending_only_api_key
RESEND_FROM=onboarding@resend.dev
RESEND_HTTP_TIMEOUT_SECONDS=15
```

Replace the sender with an address on a verified domain before sending from your own domain. Never commit `.env`, put a key in a command argument, or put credentials in a Job payload. The plugin rejects the example API key placeholder instead of trying to use it.

Configuration is resolved per setting in this order:

1. Process environment variables `RESEND_API_KEY`, `RESEND_FROM`, and `RESEND_HTTP_TIMEOUT_SECONDS`.
2. The plugin `.env` file.

Java does not load `.env` automatically. The plugin has a small parser for this example's key/value file format. When no explicit file is configured, it locates `examples/jobstream-resend/.env` from the plugin's code/JAR location; it does not depend on the shell's current directory. To use a different file, set `JOBSTREAM_RESEND_ENV_FILE` in the environment of the process that launches JobStream. The timeout defaults to 15 seconds and accepts 1–300 seconds.

Missing API key or sender configuration produces a safe execution failure. No credential value is included in error text or logs. The plugin does not log email content.

## Build and install

From the JobStream repository root, install the current core artifact into your local Maven repository. This does not change the JobStream source tree or add plugin dependencies to the core:

```powershell
Set-Location C:\path\to\JobStream
mvn -DskipTests install
```

Build and test this standalone plugin:

```powershell
Set-Location C:\path\to\JobStream\examples\jobstream-resend
mvn clean package
```

The plugin JAR is:

```text
examples\jobstream-resend\target\jobstream-resend-example-1.0.0.jar
```

Copy it into the root plugin directory without overwriting an existing file:

```powershell
Set-Location C:\path\to\JobStream
New-Item -ItemType Directory -Force plugins | Out-Null
$pluginSource = '.\examples\jobstream-resend\target\jobstream-resend-example-1.0.0.jar'
$pluginDestination = '.\plugins\jobstream-resend-example-1.0.0.jar'
if (Test-Path -LiteralPath $pluginDestination) { throw 'Plugin destination already exists; refusing to overwrite it.' }
Copy-Item -LiteralPath $pluginSource -Destination $pluginDestination
```

The JAR includes `META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider`. Both `js.bat` and `worker.bat` include `plugins\*` on the Java classpath. Existing plugin JARs are not replaced.

To remove only this example plugin, stop its Worker and remove only its named JAR:

```powershell
Remove-Item -LiteralPath .\plugins\jobstream-resend-example-1.0.0.jar
```

## Run an email Job

Start or configure Redis for your JobStream environment, then start JobStream:

```powershell
Set-Location C:\path\to\JobStream
.\js.bat
```

In the interactive menu:

1. Choose **Manage Services** and start the Scheduler.
2. Start a Worker for the queue you intend to use (for example, `default`).
3. Return to the main menu and choose **Submit a Job**.
4. Select **Send Email (`email.send`)** and enter the recipient, subject, and at least one body field.
5. Choose the queue, priority, and optional delay.
6. Review the preview and confirm submission.
7. Record the displayed Job ID and inspect its status.

The plugin logs the Job ID and Resend message ID after a successful API response. `COMPLETED` here means Resend accepted the API request; it does not prove inbox delivery. Check the Resend dashboard and the recipient's inbox/spam folder. No email is submitted automatically by plugin startup or tests; the interactive confirmation is required.

## Retry and duplicate-delivery behavior

JobStream has at-least-once execution semantics. The plugin sends the stable Job ID as Resend's `Idempotency-Key`; Resend documents that email idempotency keys are limited to 256 characters and expire after 24 hours. Retries send the same payload and same key. This reduces duplicate sends for provider retries within that window, but does not provide exactly-once delivery. A retry after the provider's retention window, changed request data, or other ambiguous external effects can still create duplicate-delivery risk. See [Resend idempotency keys](https://resend.com/docs/api-reference/emails/send-email#headers).

The executor does not run its own retry loop. HTTP/network failures and non-success status codes return a JobStream `ExecutionResult.failure`; JobStream's configured Worker retry policy determines whether to retry or dead-letter the Job.

## Automated tests

The tests use Java's local HTTP server and never contact Resend or send real emails:

```powershell
Set-Location C:\path\to\JobStream\examples\jobstream-resend
mvn test
```

They verify JSON and authorization headers, text and HTML bodies, successful response/message ID parsing, provider errors, connection failure, timeout, configuration validation, payload validation, and ServiceLoader metadata. Test credentials are fixed dummy values and are never printed.

## Troubleshooting

- **`email.send` does not appear:** confirm the JAR is in the repository's root `plugins\` directory and contains the ServiceLoader descriptor. Start the CLI using `js.bat`, which adds that directory to the classpath.
- **`RESEND_API_KEY is missing` or still has the placeholder:** edit the example `.env`, set the environment variable, or set `JOBSTREAM_RESEND_ENV_FILE` to a readable file.
- **Sender rejected:** use a sender address allowed by the Resend account. Verify the domain in Resend and update `RESEND_FROM`.
- **HTTP 401:** check that the key is valid, active, and has sending permission. Never paste the key into logs or support output.
- **HTTP 4xx:** check the recipient, sender authorization, subject, and whether at least one body field is provided. The plugin intentionally omits raw provider response bodies from Job failure messages.
- **Job remains queued:** confirm a Worker is running on the same queue and its startup output reports the provider.
- **Delayed Job remains pending:** confirm the Scheduler is running and the due time has passed.
- **Job fails after an ambiguous timeout:** inspect Resend's email activity and JobStream status before manually resubmitting; the same Job retry uses the same idempotency key only within Resend's documented retention window.

The example deliberately excludes attachments, bulk sends, templates, webhooks, campaigns, and contact management.
