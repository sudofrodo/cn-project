import asyncio
import json
import sqlite3
import protocol
import time
import countdown
import store
import session
import request_handlers as req

SERVER = "127.0.0.1"
PORT = 5050
CLIENT_HEADER = 20
VERSION = 1
EXAM_DURATION = 72000
MAX_BODY_LENGTH = 1_048_576


def _error_response(seq, status=protocol.ERR_ACK):
    header = protocol.pack_header(VERSION, 0, status, seq)
    return header, b"", False


def _discard_failed_login_sessions(writer, existing_tokens):
    for token, state in session.connections.copy().items():
        if token not in existing_tokens and state.get("connection") is writer:
            session.connections.pop(token, None)


async def _process_request(header, body, timer, writer, received_at):
    if header["version"] != VERSION:
        return _error_response(header["seq"])

    match header["msg_type"]:
        case protocol.LOGIN:
            if (
                not isinstance(body, dict)
                or not isinstance(body.get("student_id"), str)
                or not isinstance(body.get("name"), str)
            ):
                return _error_response(header["seq"])
            ack, response = await asyncio.to_thread(
                req.handle_login, writer, header, body, timer
            )
            return ack, response or b"", False

        case protocol.HEARTBEAT:
            ack, response = await asyncio.to_thread(
                req.handle_heartbeat, header, timer
            )
            return ack, response, False

        case protocol.GET_PAPER:
            ack, response = await asyncio.to_thread(
                req.handle_paper_request, header, timer
            )
            return ack, response, False

        case protocol.SAVE:
            token = header["token"]
            if (
                token not in session.connections
                or not isinstance(body, dict)
                or not isinstance(body.get("qid"), int)
                or isinstance(body.get("qid"), bool)
                or not isinstance(body.get("ans"), str)
            ):
                return _error_response(header["seq"])
            ack, response = await asyncio.to_thread(
                req.handle_save, header, body, timer
            )
            return ack, response, False

        case protocol.SUBMIT:
            if header["token"] not in session.connections:
                return _error_response(header["seq"])
            ack, response = await asyncio.to_thread(
                req.handle_submit, header, timer, received_at
            )
            return ack, response, False

        case protocol.RESUME:
            ack, response = await asyncio.to_thread(
                req.handle_resume, writer, header, timer
            )
            return ack, response, False

        case protocol.DISCONNECT:
            if header["token"] not in session.connections:
                return _error_response(header["seq"])
            ack = await asyncio.to_thread(
                req.handle_disconnect, header, timer
            )
            return ack, b"", True

        case _:
            return _error_response(header["seq"])


async def handle_client(reader, writer, timer):
    address = writer.get_extra_info("peername")
    print(f"Client Connected :  {address}")
    active_token = None
    try:
        while True:
            try:
                header_bytes = await reader.readexactly(CLIENT_HEADER)
            except asyncio.IncompleteReadError as error:
                if error.partial:
                    print(f"Client {address} disconnected during header")
                else:
                    print(f"Client closed the connection: {address}")
                break

            try:
                header = protocol.get_client_header(header_bytes)
            except UnicodeDecodeError as error:
                print(f"Invalid client header from {address}: {error}")
                break
            print("Header : ", header)

            body_length = header["length"]
            if body_length > MAX_BODY_LENGTH:
                writer.write(_error_response(header["seq"])[0])
                await writer.drain()
                break

            try:
                body_bytes = await reader.readexactly(body_length)
            except asyncio.IncompleteReadError as error:
                print(f"Client {address} disconnected during body")
                break
            received_at = time.monotonic()

            try:
                body = protocol.unpack_body(body_bytes)
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                print(f"Invalid request body from {address}: {error}")
                writer.write(_error_response(header["seq"])[0])
                await writer.drain()
                continue
            print("Body : ", body)

            existing_tokens = (
                set(session.connections.copy())
                if header["msg_type"] == protocol.LOGIN
                else set()
            )
            try:
                response_header, response_body, close_connection = (
                    await _process_request(
                        header, body, timer, writer, received_at
                    )
                )
            except sqlite3.Error as error:
                print(f"Database error for {address}: {error}")
                response_header, response_body, close_connection = (
                    _error_response(header["seq"])
                )

            writer.write(response_header + response_body)
            await writer.drain()

            status = protocol.get_server_header(response_header)["msg_type"]
            if header["msg_type"] == protocol.LOGIN and status == protocol.OK_ACK:
                response = protocol.unpack_body(response_body)
                active_token = response["token"]
            elif header["msg_type"] == protocol.LOGIN:
                _discard_failed_login_sessions(writer, existing_tokens)
            elif header["msg_type"] == protocol.RESUME and status == protocol.OK_ACK:
                active_token = header["token"]
            elif header["msg_type"] == protocol.DISCONNECT and close_connection:
                active_token = None

            if close_connection:
                break
    except ConnectionError as error:
        print(f"Connection error with {address}: {error}")
    except asyncio.IncompleteReadError as error:
        print(f"Incomplete request from {address}: {error}")
    finally:
        if active_token in session.connections:
            connection = session.connections[active_token].get("connection")
            if connection is writer:
                session.connections[active_token]["connection"] = None
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def start():
    await asyncio.to_thread(store.init_db)
    timer = await asyncio.to_thread(countdown.boot, EXAM_DURATION)

    async def client_connected(reader, writer):
        await handle_client(reader, writer, timer)

    server = await asyncio.start_server(client_connected, SERVER, PORT)
    print(f"Listening on {SERVER}:{PORT}")

    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    asyncio.run(start())
