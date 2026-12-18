import json
import struct


LOGIN = 100
GET_PAPER = 200
SAVE = 300
HEARTBEAT = 400
SUBMIT = 500
RESUME = 600
DISCONNECT = 700

EXAM_TIMER_ACK = 401
NOT_STARTED = 402
EXAM_ENDED = 403
ACK = 1000
OK_ACK = 900
SUBMIT_ACK = 950
MISSING_ACK = 405
ERR_ACK = 404
DUPLICATE_ANSWER_ACK = 333

def pack_header(version, length, msg_type, seq, token=None) -> bytes:
    data = None
    if token is None:
         data = struct.pack("!BIII",version, length, msg_type, seq)
    else:
        data = struct.pack("!BIII7s",version, length, msg_type, seq, token.encode())
    return data

def get_client_header(data) -> dict:
    version, length, msg_type, seq, token = struct.unpack("!BIII7s", data)
    return {"version" : version, "length" : length, "msg_type" : msg_type, "seq": seq, "token": token.decode()}

def get_server_header(data) -> dict:
    version, length, msg_type, seq = struct.unpack("!BIII", data)
    return {"version" : version, "length" : length, "msg_type" : msg_type, "seq": seq}

def pack_login_body(stu_id, name) -> bytes:
    return json.dumps({"student_id" : stu_id, "name":name}).encode()
    
def pack_save_body(qid , ans) -> bytes:
    return json.dumps({"qid" : qid, "ans" : ans}).encode()
    
def pack_submit_body(final_count) -> bytes:
    return json.dumps({"final_count" : final_count}).encode()

def pack_resume_body(last_acked_seq) -> bytes:
    return json.dumps({"last_acked_seq" : last_acked_seq}).encode()

def unpack_body(body_bytes):
    if body_bytes:
        return json.loads(body_bytes)
    else:
        return {}

def pack_ack_body(msg_type,time,**kwargs) -> bytes:
    ack_dict = {"time_remaining" : time}
    data = None
    if msg_type == LOGIN:
        ack_dict.update({"token": kwargs["token"]})
    if msg_type == GET_PAPER:
        ack_dict.update({"paper": kwargs["paper"]}) 
    if msg_type == SUBMIT:
        ack_dict.update({"num_saves_held": kwargs["num_saves_held"]})
    if msg_type == RESUME:
       ack_dict.update({"sequence_held": kwargs["sequence_held"]})
    if "ended" in kwargs:
        ack_dict["ended"] = kwargs["ended"]
    data = json.dumps(ack_dict).encode()
    return data


