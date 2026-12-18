#timing conditions are written by ai agent.
import session
import protocol
import store
import json

VERSION = 1
SUBMIT_GRACE_SECONDS = 5 * 60


def _not_started_status(timer):
    if timer is None:
        return protocol.EXAM_TIMER_ACK
    if not timer.is_started():
        return protocol.NOT_STARTED
    return None


def _timing_rejection(header, status):
    return protocol.pack_header(VERSION, 0, status, header["seq"])

def recv_exact(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise ConnectionError("Connection Error")
        data.extend(chunk)
    return bytes(data)

def handle_login(conn,header, body, timer):
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, status), b""
    if timer.is_ended_at():
        return _timing_rejection(header, protocol.EXAM_ENDED), b""

    token = session.add_connection(body["student_id"], conn)
    student_stored = store.insert_student(body)
    session_stored = store.insert_session(token, body["student_id"])
    response = None
    login_ack = None
    if(student_stored == 1 and session_stored == 1):
        response = protocol.pack_ack_body(protocol.LOGIN, timer.remaining(),token=token)
        login_ack = protocol.pack_header(VERSION,len(response),protocol.OK_ACK,header["seq"])
    else:
        login_ack = protocol.pack_header(VERSION,0,protocol.ERR_ACK,header["seq"])
    return (login_ack,response)

def handle_heartbeat(header, timer):
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, protocol.EXAM_TIMER_ACK), b""

    remaining = timer.remaining()
    response = protocol.pack_ack_body(
        protocol.HEARTBEAT, remaining, ended=remaining <= 0
    )
    heartbeat_ack = protocol.pack_header(VERSION,len(response),protocol.OK_ACK,header["seq"])
    return(heartbeat_ack, response)

def handle_paper_request(header, timer):
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, status), b""
    if timer.is_ended_at():
        return _timing_rejection(header, protocol.EXAM_ENDED), b""

    with open("paper.json", "r") as f:
        payload = json.load(f)
    response = protocol.pack_ack_body(protocol.GET_PAPER,timer.remaining(),paper=payload)
    paper_ack = protocol.pack_header(VERSION,len(response),protocol.ACK,header["seq"])
    return(paper_ack, response)

def handle_save(header,body, timer):
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, status), b""
    if timer.is_ended_at():
        return _timing_rejection(header, protocol.EXAM_ENDED), b""

    duplicate = False
    token = header["token"]
    seq = header["seq"]
    qid = body["qid"]
    ans = body["ans"]

    student_id  = session.connections[token]["student_id"]    
    saved_answers = session.connections[token]["answers"]

    if session.connections[token]["submitted"] or store.check_submission(student_id):
        return _timing_rejection(header, protocol.DUPLICATE_ANSWER_ACK), b""
    
    for id in saved_answers:
        if (id == qid and saved_answers[id] == seq):
                        duplicate = True
    
    saved = store.insert_answer(student_id,qid,ans,seq)
    save_res = protocol.pack_ack_body(protocol.SAVE,timer.remaining())

    if (saved == 1):
        session.connections[token]["answers"][qid] = seq
        save_ack = protocol.pack_header(VERSION,len(save_res), protocol.OK_ACK, seq)
    elif (duplicate):
        save_ack = protocol.pack_header(VERSION,len(save_res), protocol.DUPLICATE_ANSWER_ACK, seq)
    else:
        save_ack = protocol.pack_header(VERSION,len(save_res), protocol.ERR_ACK, seq)    

    return (save_ack, save_res)

def handle_submit(header, timer, received_at):
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, status), b""
    if not timer.accepts_submit_at(received_at, SUBMIT_GRACE_SECONDS):
        return _timing_rejection(header, protocol.EXAM_ENDED), b""

    token = header["token"]
    student_id = session.connections[token]["student_id"]
    answers_held = len(store.get_stored_answers(student_id))
    submit_res = protocol.pack_ack_body(protocol.SUBMIT, timer.remaining(),num_saves_held=answers_held)

    if store.check_submission(student_id):
        submit_ack = protocol.pack_header(VERSION, len(submit_res), protocol.DUPLICATE_ANSWER_ACK, header["seq"])
    else:
        store.insert_submission(student_id)
        session.connections[token]["submitted"] = True
        submit_ack = protocol.pack_header(VERSION, len(submit_res), protocol.OK_ACK, header["seq"])
    return (submit_ack, submit_res)

def handle_resume(conn, header, timer):
    token = header["token"]
    status = _not_started_status(timer)
    if status is not None:
        return _timing_rejection(header, status), b""

    if token not in session.connections:
        resume_res = protocol.pack_ack_body(protocol.RESUME, timer.remaining(), sequence_held=[])
        resume_ack = protocol.pack_header(VERSION, len(resume_res), protocol.ERR_ACK, header["seq"])
        return (resume_ack, resume_res)

    student_id = session.connections[token]["student_id"]
    saved_answers = store.get_stored_answers(student_id)
    resume_res = protocol.pack_ack_body(protocol.RESUME, timer.remaining(), sequence_held=saved_answers)
    
    if session.connections[token]["connection"] == None:
        session.connections[token]["connection"] = conn
        resume_ack = protocol.pack_header(VERSION, len(resume_res), protocol.OK_ACK, header["seq"])
        return (resume_ack, resume_res)
    else:
        resume_ack = protocol.pack_header(VERSION, len(resume_res), protocol.DUPLICATE_ANSWER_ACK, header["seq"])
        return (resume_ack, resume_res)

    #session.connections[token]["connection"] is not None
def handle_disconnect(header, _):
    token = header["token"]
    session.connections[token]["connection"] = None
    disconnect_ack = protocol.pack_header(VERSION,0,protocol.OK_ACK,header["seq"])
    return disconnect_ack