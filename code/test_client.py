import socket
import protocol

HEADER = 13
PORT = 5050
VERSION  = 1
num = 228

SERVER = "127.0.0.1"
ADDR = (SERVER, PORT)

client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect(ADDR)

def send(msg):
    client.sendall(msg)
   
def recv_exact(size):
    data = bytearray()
    while len(data) < size:
        chunk = client.recv(size - len(data))
        if not chunk:
            raise ConnectionError("Connection Error")
        data.extend(chunk)
    return bytes(data)

id = "SP25-BSE-"
id = id + str(num)


print("===============================LOGIN======================================")

login_body = protocol.pack_login_body(id, "Akhtar")
login_header = protocol.pack_header(1,len(login_body),protocol.LOGIN,1,"abcd123")

send(login_header)
send(login_body)
response_header = protocol.get_server_header(recv_exact(HEADER))
response_body = protocol.unpack_body(recv_exact(response_header["length"]))

print("LOGIN response header:", response_header)
print("LOGIN response body:", response_body)

if response_header["msg_type"] != protocol.OK_ACK:
    raise RuntimeError("LOGIN did not receive OK_ACK")

token = response_body["token"]

print("==============================HEARTBEAT====================================")

heartbeat_header = protocol.pack_header(VERSION,0,protocol.HEARTBEAT,2,token)
send(heartbeat_header)
beat_res_header = protocol.get_server_header(recv_exact(HEADER))
beat_res_body = protocol.unpack_body(recv_exact(beat_res_header["length"]))

print(beat_res_header)
print(beat_res_body)


print("==============================PAPER REQUEST====================================")

paper_header = protocol.pack_header(VERSION,0,protocol.GET_PAPER,3,token)
send(paper_header)
paper_res_head = protocol.get_server_header(client.recv(HEADER))
paper_res_body = protocol.unpack_body(recv_exact(paper_res_head["length"]))

print(paper_res_head)
#print(paper_res_body)

def test_save(qid, answer, seq, label):
    print(f"\n=============================== {label} ===============================\n")

    body = protocol.pack_save_body(qid, answer)
    header = protocol.pack_header(
        VERSION, len(body), protocol.SAVE, seq, token
    )

    send(header)
    send(body)

    response_header = protocol.get_server_header(recv_exact(HEADER))
    response_body = protocol.unpack_body(
        recv_exact(response_header["length"])
    )

    print(response_header)
    print(response_body)

test_save(10, "D", 4, "SAVE QUESTION 10")
test_save(10, "F", 5, "SAVE QUESTION 10 WITH NEW SEQ")
test_save(20, "E", 6, "SAVE QUESTION 20")
test_save(10,"B",3,"SAVE QUESTION 10 WITH OLD SEQ")

print("=============================SUBMIT=================================================")

submit_body = protocol.pack_submit_body(2)
submit_header = protocol.pack_header(VERSION, len(submit_body), protocol.SUBMIT,10,token)
send(submit_header)
send(submit_body)
submit_res_header = protocol.get_server_header(recv_exact(HEADER))
submit_res_body = protocol.unpack_body(recv_exact(submit_res_header["length"]))
print(submit_res_header)
print(submit_res_body)

print("=============================DUPLICATE SUBMIT==========================================")
submit_body = protocol.pack_submit_body(2)
submit_header = protocol.pack_header(VERSION, len(submit_body), protocol.SUBMIT,10,token)
send(submit_header)
send(submit_body)
submit_res_header = protocol.get_server_header(recv_exact(HEADER))
submit_res_body = protocol.unpack_body(recv_exact(submit_res_header["length"]))
print(submit_res_header)
print(submit_res_body)


print("================================RESUME=================================================")
client.close()

client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect(ADDR)

resume_body = protocol.pack_resume_body(10)
resume_header = protocol.pack_header(VERSION, len(resume_body), protocol.RESUME, 11, token)
send(resume_header)
send(resume_body)
resume_res_header = protocol.get_server_header(recv_exact(HEADER))
resume_res_body = protocol.unpack_body(recv_exact(resume_res_header["length"]))
print(resume_res_header)
print(resume_res_body)

print("=============================DISCONNECT===================================================")
disconnect_header = protocol.pack_header(VERSION,0,protocol.DISCONNECT,12,token)
send(disconnect_header)
disconnect_res_header = protocol.get_server_header(recv_exact(HEADER))
print(disconnect_res_header)