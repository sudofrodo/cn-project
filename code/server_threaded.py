import socket
import threading
import time
import protocol
import request_handlers as req
import countdown as cd
from store import init_db

PORT = 5050
SERVER = socket.gethostbyname(socket.gethostname())
ADDR = (SERVER, PORT)
CLIENT_HEADER = 20
SERVER_HEADER = 13
EXAM_DURATION = 72000


server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(ADDR)

def handle_clients(conn, addr, timer):
    print(f"[NEW CONNECTION] {addr} connected.")
    connected = True
    while connected:
        try:
            data = req.recv_exact(conn, CLIENT_HEADER)
        except ConnectionError:
            print(f"[DISCONNECTED] {addr}")
            break

        received_at = time.monotonic()
        header = protocol.get_client_header(data)
        print(header)

        message_length = header["length"]
        if message_length != 0:
            body_data = req.recv_exact(conn, message_length)
            received_at = time.monotonic()
            body = protocol.unpack_body(body_data)
        else:
            body = {}

        match header["msg_type"]:
            case protocol.LOGIN:
                login_ack, login_res = req.handle_login(conn,header,body,timer)
                conn.sendall(login_ack)
                if login_res:
                    conn.sendall(login_res)

            case protocol.HEARTBEAT:
                beat_ack, beat_res = req.handle_heartbeat(header,timer)
                conn.sendall(beat_ack)
                conn.sendall(beat_res)

            case protocol.GET_PAPER:
                paper_ack, paper_res = req.handle_paper_request(header,timer)
                conn.sendall(paper_ack)
                conn.sendall(paper_res)

            case protocol.SAVE:
                save_ack, save_res = req.handle_save(header,body,timer)
                conn.sendall(save_ack)
                conn.sendall(save_res)

            case protocol.SUBMIT:
                submit_ack, submit_res = req.handle_submit(header,timer,received_at)
                conn.sendall(submit_ack)
                conn.sendall(submit_res)

            case protocol.RESUME:
                resume_ack, resume_res = req.handle_resume(conn, header,timer)
                conn.sendall(resume_ack)
                conn.sendall(resume_res)

            case protocol.DISCONNECT:
                disconnect_ack = req.handle_disconnect(header,timer)
                conn.sendall(disconnect_ack)
                
    conn.close()

def start():
    timer = cd.boot(EXAM_DURATION)
    init_db()
    server.listen()
    print(f"[LISTENING] Server is listening on {SERVER}")
    while True:
        conn, addr = server.accept()
        thread = threading.Thread(target=handle_clients, args=(conn, addr, timer))
        thread.start()
        print(f"[ACTIVE CONNECTIONS] {threading.active_count() - 2}")
   

print("[STARTING] Server is starting ...")
start()




#def prepare_ack(type, ):

