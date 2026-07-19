# Authentication and security

The tool maps `kafka-consumer-test.security.*` to native Kafka client properties. **Never commit real passwords, keytabs, private keys, or JAAS content.** Use environment variables and local secret stores.

## Security modes

| Mode | Kafka protocol | Authentication |
|------|----------------|----------------|
| `PLAINTEXT` | `PLAINTEXT` | None |
| `SSL` | `SSL` | TLS (server only) |
| `MTLS` | `SSL` | TLS + client certificate |
| `SASL_PLAINTEXT_GSSAPI` | `SASL_PLAINTEXT` | Kerberos (GSSAPI) |
| `SASL_SSL_GSSAPI` | `SASL_SSL` | TLS + Kerberos |

## TLS / mTLS

```yaml
kafka-consumer-test:
  security:
    mode: MTLS
    truststore-path: ${TRUSTSTORE_PATH}
    truststore-password: ${TRUSTSTORE_PASSWORD}
    keystore-path: ${KEYSTORE_PATH}
    keystore-password: ${KEYSTORE_PASSWORD}
    key-password: ${KEY_PASSWORD:${KEYSTORE_PASSWORD}}
    endpoint-identification-algorithm: https
```

| Property | Purpose |
|----------|---------|
| `truststore-path` / `truststore-password` | Trust broker certificates |
| `keystore-path` / `keystore-password` | Client identity (mTLS) |
| `key-password` | Optional separate key password |
| `endpoint-identification-algorithm` | Set to empty string to disable hostname verification (not recommended) |

Example snippet: `config/security/mtls.yaml`  
Runnable example: `config/runs/local-mtls.yaml`  
Profile defaults: `src/main/resources/application-secure.yaml`

## Kerberos (GSSAPI)

### Keytab (recommended for CI and servers)

```yaml
kafka-consumer-test:
  security:
    mode: SASL_SSL_GSSAPI
    truststore-path: ${TRUSTSTORE_PATH}
    truststore-password: ${TRUSTSTORE_PASSWORD}
    keytab-path: ${KEYTAB_PATH}
    principal: ${KERBEROS_PRINCIPAL}
    service-name: kafka
    use-ticket-cache: false
```

Fictional principal example: `kct/broker.example.test@EXAMPLE.TEST`

### Ticket cache (interactive workstations)

```yaml
kafka-consumer-test:
  security:
    mode: SASL_PLAINTEXT_GSSAPI
    principal: ${KERBEROS_PRINCIPAL}
    use-ticket-cache: true
    service-name: kafka
```

### Custom JAAS

When `security.jaas-config` is set, it is passed verbatim as `sasl.jaas.config` and overrides the built-in keytab/ticket-cache template.

## Secret handling

The tool masks sensitive values in:

- Validation and effective-config output
- Log messages and exception text
- CSV `error` columns
- JSON/console summaries (`configSnapshot`)

Properties containing `password`, `jaas`, `keytab`, `secret`, `credential`, or `token` are sanitized.

## Environment setup checklist

1. Place truststore/keystore/keytab files outside the repository.
2. Export paths and passwords as environment variables.
3. Validate without connecting:

   ```bash
   bin/validate-config.sh config/runs/local-mtls.yaml
   ```

4. Inspect effective (sanitized) configuration:

   ```bash
   bin/show-effective-config.sh config/runs/local-gssapi.yaml
   ```

## Fictional broker endpoints

Example configs use `broker.example.test:9092` (PLAINTEXT) and `:9093` (TLS/SASL_SSL). Replace with your cluster endpoints before running against real infrastructure.
