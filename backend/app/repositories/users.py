"""SQL of users, login sessions and WebSocket tickets (tables app_user, auth_session, ws_ticket)."""

from psycopg import AsyncConnection

from ._sql import one


async def find_by_credentials(conn: AsyncConnection, login: str, password: str) -> dict | None:
    """bcrypt is checked by pgcrypto: the hash never leaves the database."""
    return await one(
        conn,
        "SELECT id FROM app_user WHERE login = %s AND password_hash = crypt(%s, password_hash)",
        [login, password],
    )


async def create_auth_session(
    conn: AsyncConnection, session_id: str, token_hash: str, user_id: str, ttl_s: int
) -> dict:
    return await one(
        conn,
        """INSERT INTO auth_session (id, token_hash, user_id, expires_at)
           VALUES (%s, %s, %s, now() + make_interval(secs => %s)) RETURNING expires_at""",
        [session_id, token_hash, user_id, ttl_s],
    )


async def find_by_token(conn: AsyncConnection, token_hash: str) -> dict | None:
    return await one(
        conn,
        """SELECT s.id AS auth_session_id, s.expires_at, u.id, u.login, u.name, u.role
           FROM auth_session s JOIN app_user u ON u.id = s.user_id
           WHERE s.token_hash = %s AND s.expires_at > now()""",
        [token_hash],
    )


async def delete_auth_session(conn: AsyncConnection, auth_session_id: str) -> bool:
    return await one(conn, "DELETE FROM auth_session WHERE id = %s RETURNING id", [auth_session_id]) is not None


async def create_ws_ticket(
    conn: AsyncConnection, ticket_hash: str, user_id: str, auth_session_id: str, ttl_s: int
) -> dict:
    return await one(
        conn,
        """INSERT INTO ws_ticket (ticket_hash, user_id, auth_session_id, expires_at)
           VALUES (%s, %s, %s, now() + make_interval(secs => %s)) RETURNING expires_at""",
        [ticket_hash, user_id, auth_session_id, ttl_s],
    )


async def use_ws_ticket(conn: AsyncConnection, ticket_hash: str) -> dict | None:
    """One atomic statement: a ticket is valid once, before its expiry, while its login is alive."""
    return await one(
        conn,
        """UPDATE ws_ticket t SET used_at = now()
           FROM auth_session s
           WHERE t.ticket_hash = %s AND t.used_at IS NULL AND t.expires_at > now()
             AND s.id = t.auth_session_id AND s.expires_at > now()
           RETURNING t.user_id, t.auth_session_id, s.expires_at""",
        [ticket_hash],
    )


async def delete_expired_logins(conn: AsyncConnection, batch: int) -> int:
    cursor = await conn.execute(
        """DELETE FROM auth_session WHERE ctid IN (
             SELECT ctid FROM auth_session WHERE expires_at <= now() LIMIT %s FOR UPDATE SKIP LOCKED)""",
        [batch],
    )
    return cursor.rowcount


async def delete_old_tickets(conn: AsyncConnection, batch: int) -> int:
    cursor = await conn.execute(
        """DELETE FROM ws_ticket WHERE ctid IN (
             SELECT ctid FROM ws_ticket WHERE expires_at <= now() - interval '5 minutes'
             LIMIT %s FOR UPDATE SKIP LOCKED)""",
        [batch],
    )
    return cursor.rowcount
