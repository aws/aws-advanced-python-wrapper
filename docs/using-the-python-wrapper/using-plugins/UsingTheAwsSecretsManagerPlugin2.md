# AWS Secrets Manager Plugin v2

The AWS Secrets Manager Plugin v2 fetches database credentials from [AWS Secrets Manager](https://aws.amazon.com/secrets-manager/), like the [AWS Secrets Manager Plugin](./UsingTheAwsSecretsManagerPlugin.md).
When the cached secret has expired, it connects with that secret at once and fetches the new value in the background.
Unless this page says otherwise, the AWS Secrets Manager Plugin page also applies to this plugin.

## Differences between the AWS Secrets Manager Plugin and the AWS Secrets Manager Plugin v2

| Case | `aws_secrets_manager` | `aws_secrets_manager_v2` |
|---|---|---|
| The cached secret is older than `secrets_manager_expiration` | Fetches the secret and waits for it. | Until 30 minutes after the fetch, connects with the cached secret at once and fetches the secret in the background. After that, fetches the secret and waits for it. |
| The cached secret is older than `secrets_manager_expiration`, and AWS Secrets Manager is unreachable | The connection fails. | Until 30 minutes after the fetch, connects with the cached secret. |
| Many connections need the same secret at once | Each connection fetches the secret. | The connections share one fetch. |
| The fetched secret is not a JSON object with both keys | Depending on the secret, and on whether the connection uses `AwsWrapperConnection` or the async wrapper, caches the secret and fails until it expires, connects with the `user` and `password` passed to the connection, fails with an `AwsWrapperError` and caches nothing, or raises a `TypeError`. | Does not cache the secret. A connection that waits for the fetch fails. After a failed background fetch, connections keep using the cached secret. |
| A `BotoCoreError`, such as a read timeout or an unknown `aws_profile` | Most reach the application unwrapped. | The connection fails with an `AwsWrapperError`. |

## Enabling the AWS Secrets Manager Plugin v2

> [!WARNING]\
> This plugin requires the AWS SDK for Python, [Boto3](https://pypi.org/project/boto3/), and valid AWS credentials, as the AWS Secrets Manager Plugin does.
> See the [AWS credentials documentation](../AwsCredentials.md).

To enable the plugin, add the plugin code `aws_secrets_manager_v2` to the [`plugins`](../UsingThePythonWrapper.md#connection-plugin-manager-parameters) value.
The plugin works with `AwsWrapperConnection` and with the async wrapper (`aws_advanced_python_wrapper.aio`).

> [!IMPORTANT]\
> Load either `aws_secrets_manager` or `aws_secrets_manager_v2`, not both.
> With both, `aws_secrets_manager` runs first, and each connection that finds no cached secret waits for a fetch of its own.
> If you set `secrets_manager_expiration`, it also fetches an expired secret before the connection opens, so the connection waits for that fetch too.

## AWS Secrets Manager Plugin v2 Parameters

The plugin uses the parameters of the AWS Secrets Manager Plugin and adds none.
Only the valid values of the key parameters and of `secrets_manager_expiration`, and the default of `secrets_manager_expiration`, differ.

| Parameter | Value | Required | Description | Default Value |
|---|:---:|:---:|---|---|
| `secrets_manager_secret_id` | String | Yes | The secret name or the secret ARN. | `None` |
| `secrets_manager_region` | String | Yes, unless `secrets_manager_secret_id` is a secret ARN | The region the secret is in. When it is not set, the plugin takes the region from the secret ARN. | `None` |
| `secrets_manager_endpoint` | String | No | A URL to fetch the secret from instead of the regional endpoint, with a protocol, for example `http://localhost:1234`. | `None` |
| `secrets_manager_secret_username_key` | String | No | The key in the JSON secret that holds the username. An empty string fails the connection with an `AwsWrapperError`. | `username` |
| `secrets_manager_secret_password_key` | String | No | The key in the JSON secret that holds the password. An empty string fails the connection with an `AwsWrapperError`. | `password` |
| `secrets_manager_expiration` | int | No | The time in seconds after a fetch at which the cached secret expires. A value below 300 becomes 300, and the plugin logs a warning. A negative value fails the connection with an `AwsWrapperError`. | `870` |

## How the plugin uses the cached secret

The plugin checks the time since the cached secret was fetched.

- Before `secrets_manager_expiration`, the plugin connects with the cached secret and does not call AWS Secrets Manager.
- From `secrets_manager_expiration` until 30 minutes after the fetch, the plugin connects with the cached secret at once and starts a fetch in the background.
  Only one background fetch runs for a secret at a time.
- With no cached secret, or 30 minutes or more after the fetch, the plugin fetches the secret and waits for it.
  Connections that need the same secret wait for the same fetch.
  After 60 seconds without an answer, the connection fails with an `AwsWrapperError`.

If `secrets_manager_expiration` is 1800 or more, the plugin never connects with an expired secret.

If the database rejects the cached secret, the plugin fetches the secret again and retries the connection once.
A fetch already running in the background serves this retry.
If the database rejects a secret the plugin has just fetched, the connection fails without a retry.

The secret must be a JSON object that holds both keys.
When a fetched secret is not, the plugin does not cache it.
A connection that waits for that fetch fails with an `AwsWrapperError`.

If a background fetch fails, the plugin logs a warning and keeps the cached secret.
The next connection after the expiration starts another fetch.

Each fetch runs on its own daemon thread named `aws-sm2-refresh`, so the Python process can exit while a fetch is still waiting for AWS Secrets Manager.

### Cache sharing

Both plugins use the same cached secrets.
A secret that one plugin fetched is used by the other, and each plugin applies its own `secrets_manager_expiration` to the time of the fetch.
Two connections that read different keys from the same secret, with `secrets_manager_secret_username_key` or `secrets_manager_secret_password_key`, use separate cached secrets.

## Security considerations

After a secret is rotated, a connection made after `secrets_manager_expiration` can use the previous password until the background fetch finishes.
If the background fetch fails, connections can use the previous password until 30 minutes after the previous fetch.
If the database still accepts the previous password, as it can during a rotation with alternating users, those connections succeed.
If the database rejects it, the connection fetches the new secret and retries, as described above.

If you rotate a secret because the password has been exposed, change the password in the database as well, so that the previous password stops working at once.
If your application must never connect with a secret older than `secrets_manager_expiration`, use the AWS Secrets Manager Plugin.

## Telemetry

With this plugin, the `secrets_manager.fetch_credentials.count` counter counts the calls to AWS Secrets Manager, including background fetches.
A connection that uses the cached secret, fresh or expired, does not increment it.
With `AwsWrapperConnection`, the `aws_secrets_manager` plugin increments the counter on every connection, so the counter drops when you change to `aws_secrets_manager_v2`.

The `fetch credentials` trace has the attribute `force_fetch`, which is `True` when the plugin fetches the secret again after the database rejected it.
It has the attribute `used_stale_credentials` set to `True` when the plugin connected with an expired secret.

## Sample code

To change from the AWS Secrets Manager Plugin, change only the plugin code.

```python
awsconn = AwsWrapperConnection.connect(
        psycopg.Connection.connect,
        host="database.cluster-xyz.us-east-1.rds.amazonaws.com",
        dbname="postgres",
        secrets_manager_secret_id="secret_name",
        secrets_manager_region="us-east-2",
        plugins="aws_secrets_manager_v2"
)
```

The [PostgreSQL](../../examples/PGSecretsManager.py) and [MySQL](../../examples/MySQLSecretsManager.py) examples of the AWS Secrets Manager Plugin also work with this plugin when you set `plugins="aws_secrets_manager_v2"`.
