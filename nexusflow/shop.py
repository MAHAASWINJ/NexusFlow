"""A real WooCommerce shop on this machine: free, open source, no account, no Docker and no MySQL.

    python -m nexusflow.stack fetch --shop      PHP (Windows), WordPress, WooCommerce; checksums pinned
    python -m nexusflow.shop init               install it, load WooCommerce's sample catalogue, connect the webhooks
    python -m nexusflow.stack up webhooks shop  then open http://127.0.0.1:18090

Its orders are real records of real shop software, placed by whoever opens the page on this machine. They are
marked as test orders and never counted as revenue. A shop with customers belongs on a web host: NexusFlow connects
to that one the same way (docs/woocommerce.md).

It runs on PHP's built-in web server with an SQLite database, meant for one machine. Do not expose it.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

from nexusflow.config import ROOT, Settings, get_settings

PORT = 18090
URL = f"http://127.0.0.1:{PORT}"
TOOLS = ROOT / "tools" / "shop"
FILES = ROOT / "infra" / "shop"
PHP_INI = """extension_dir="{ext}"
extension=curl
extension=gd
extension=intl
extension=mbstring
extension=openssl
extension=pdo_sqlite
extension=sqlite3
extension=fileinfo
extension=exif
zend_extension=opcache
opcache.enable_cli=1
"""
PHP_OPTIONS = ("-d", "memory_limit=256M", "-d", "max_execution_time=120")


def site(s: Settings) -> Path:
    return s.data_dir / "woocommerce" / "site"


def php() -> list[str]:
    """The fetched PHP on Windows, the system's elsewhere (it needs the sqlite3, mbstring, xml and curl modules)."""
    local = TOOLS / "php" / "php.exe"
    if local.exists():
        return [str(local), "-c", str(TOOLS / "php" / "php.ini"), *PHP_OPTIONS]
    found = shutil.which("php")
    if not found:
        raise SystemExit("PHP is not installed; run: python -m nexusflow.stack fetch --shop")
    return [found, *PHP_OPTIONS]


def command(s: Settings) -> list[str]:
    root = site(s)
    if not (root / "wp-config.php").exists():
        raise SystemExit("the shop is not installed; run: python -m nexusflow.shop init")
    # Without a router script this server hands every address that is not a file to WordPress, which is what is needed.
    return [*php(), "-S", f"127.0.0.1:{PORT}", "-t", str(root)]


def wp(s: Settings, *args: str, stdin: str | None = None, env: dict[str, str] | None = None) -> str:
    home = s.data_dir / "tmp" / "wp-cli"
    home.mkdir(parents=True, exist_ok=True)
    cmd = [*php(), str(TOOLS / "wp-cli.phar"), f"--path={site(s)}", "--no-color", *args]
    full = {**os.environ, "WP_CLI_CACHE_DIR": str(home), "WP_CLI_CONFIG_PATH": str(home / "none.yml"), **(env or {})}
    p = subprocess.run(cmd, input=stdin, env=full, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if p.returncode:  # the arguments can hold a password, so they are not shown
        raise SystemExit(f"wp {' '.join(args[:2])} failed: {(p.stderr or p.stdout)[-1500:]}")
    return p.stdout


def _write_env(values: dict[str, str]) -> None:
    path = ROOT / ".env"
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    kept = [ln for ln in lines if ln.partition("=")[0].strip() not in values]
    part = path.with_name(".env.part")
    part.write_text("\n".join([*kept, *(f"{k}={v}" for k, v in values.items())]) + "\n", encoding="utf-8")
    part.replace(path)


def _copy_site(root: Path) -> None:
    source = TOOLS / "wordpress"
    if not source.is_dir():
        raise SystemExit("WordPress is not downloaded; run: python -m nexusflow.stack fetch --shop")
    if not (root / "wp-load.php").exists():
        shutil.copytree(source, root, dirs_exist_ok=True)
    content = root / "wp-content"
    (root.parent / "logs").mkdir(exist_ok=True)
    (content / "mu-plugins").mkdir(exist_ok=True)
    shutil.copyfile(FILES / "nexusflow.php", content / "mu-plugins" / "nexusflow.php")
    plugin = content / "plugins" / "sqlite-database-integration"
    drop_in = (plugin / "db.copy").read_text(encoding="utf-8")
    drop_in = drop_in.replace("{SQLITE_IMPLEMENTATION_FOLDER_PATH}", plugin.as_posix())
    drop_in = drop_in.replace("{SQLITE_PLUGIN}", "sqlite-database-integration/load.php")
    (content / "db.php").write_text(drop_in, encoding="utf-8")


# The database and the logs are outside the folder that the web server offers.
CONFIG = """define( 'DB_PATH', '{home}/shop.sqlite' );
define( 'WC_LOG_DIR', '{home}/logs/' );
define( 'DISABLE_WP_CRON', true );
define( 'AUTOMATIC_UPDATER_DISABLED', true );
define( 'DISALLOW_FILE_EDIT', true );
define( 'WP_ENVIRONMENT_TYPE', 'local' );
"""


def init(s: Settings, currency: str = "USD") -> dict[str, object]:
    """Installs what is missing. An existing shop keeps its orders, products and password."""
    from nexusflow.connectors.woocommerce import TOPICS

    if s.woocommerce_url and s.woocommerce_url.rstrip("/") != URL:
        raise SystemExit(f"WOOCOMMERCE_URL already names another shop ({s.woocommerce_url}); remove it from .env first")
    root = site(s)
    _copy_site(root)
    if not (root / "wp-config.php").exists():  # the database is a file; name and login are placeholders
        args = ("--dbname=shop", "--dbuser=unused", "--dbpass=unused", "--skip-check", "--extra-php")
        wp(s, "config", "create", *args, stdin=CONFIG.replace("{home}", root.parent.as_posix()))
    note = root.parent / "admin.txt"
    if not (root.parent / "shop.sqlite").exists():
        password = secrets.token_urlsafe(18)
        note.touch(mode=0o600)
        note.write_text(f"{URL}/wp-admin\nadmin\n{password}\n", encoding="utf-8")
        wp(s, "core", "install", f"--url={URL}", "--title=NexusFlow test shop", "--admin_user=admin",
           "--admin_email=admin@example.com", "--skip-email", "--prompt=admin_password",
           stdin=f"{password}\n")  # fmt: skip
    # Also for an existing shop, whose installation may have been interrupted here. Without an installed theme every
    # page of the shop is blank, although its API works. Another theme chosen since is kept.
    wp(s, "plugin", "activate", "sqlite-database-integration", "woocommerce")
    if not wp(s, "theme", "list", "--status=active", "--field=name").strip():
        wp(s, "theme", "activate", "storefront")
    known = s.woocommerce_webhook_secret.get_secret_value() if s.woocommerce_webhook_secret else ""
    secret = known or secrets.token_urlsafe(32)
    new_key = not (s.woocommerce_consumer_key and s.woocommerce_consumer_secret)
    env = {"SHOP_WEBHOOK_SECRET": secret, "SHOP_RECEIVER_PORT": str(s.receiver_port), "SHOP_CURRENCY": currency,
           "SHOP_TOPICS": ",".join(TOPICS), "SHOP_NEW_KEY": "1" if new_key else "0"}  # fmt: skip
    text = wp(s, "eval-file", str(FILES / "setup.php"), env=env)
    line = next((ln for ln in text.splitlines() if ln.startswith("NEXUSFLOW:")), None)
    if line is None:
        raise SystemExit(f"setup did not finish: {text[-1500:]}")
    out = json.loads(line.partition(":")[2])
    values = {"WOOCOMMERCE_URL": URL, "WOOCOMMERCE_WEBHOOK_SECRET": secret}
    if "key" in out:
        values |= {"WOOCOMMERCE_CONSUMER_KEY": out["key"], "WOOCOMMERCE_CONSUMER_SECRET": out["secret"]}
    _write_env(values)
    return {"shop": URL, "products": out["products"], "admin_login": str(note), "written_to_env": sorted(values)}


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m nexusflow.shop")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="install and connect the shop").add_argument("--currency", default="USD")
    cli = sub.add_parser("wp", help="run a WP-CLI command in the shop")
    cli.add_argument("args", nargs=argparse.REMAINDER)
    args = p.parse_args()
    if args.cmd == "wp":
        sys.stdout.write(wp(get_settings(), *args.args))
    else:
        print(json.dumps(init(get_settings(), args.currency), indent=2))
        print("next: python -m nexusflow.stack down api flows; then: up all webhooks shop (they read .env at start)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
