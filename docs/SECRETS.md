# Credentials

**Default: `.env`.** `scripts/init_env.py` fills it with random passwords. It is git-ignored, and no value is
logged. For one person on one machine this is enough, and OpenBao below adds no real protection.

**Optional: [OpenBao](https://openbao.org)**, the open-source fork of HashiCorp Vault (MPL-2.0). It is useful when
several people or machines share credentials, or when none may be kept in `.env`.

```powershell
python -m nexusflow.stack fetch --secrets
python -m nexusflow.stack up secrets                     # 127.0.0.1:18200
python -m nexusflow.secret_store init                    # once
python -m nexusflow.secret_store import-env              # copies the credentials from .env
python -m nexusflow.secret_store set SHOPIFY_CLIENT_SECRET   # asks for the value without showing it
python -m nexusflow.secret_store list                    # names only
```

Then set `SECRETS_BACKEND=openbao` in `.env`, delete the credentials from it and restart. From then on OpenBao has to
run before anything else starts, so begin with `python -m nexusflow.stack up secrets` while `.env` still has them or
set `POSTGRES_PASSWORD` and `JWT_SECRET` in that window.

- Order: a variable set in the window wins, then OpenBao, then `.env`.
- If OpenBao cannot be read, services do not start. They never continue with other credentials.
- Services use a token that can only read this one entry.
- After a restart the server unlocks itself with `data/openbao/unseal.key`. **Whoever can read `data/openbao` can read
  every credential**, and losing the folder loses them: restrict it and back it up.
- Another server: set `OPENBAO_ADDR` and `OPENBAO_TOKEN` (or `OPENBAO_TOKEN_FILE`).
