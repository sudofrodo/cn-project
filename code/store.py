import sqlite3

def get_connection():
    return sqlite3.connect("exam.db" , isolation_level=None)


def init_db():
    conn = get_connection()
    c = conn.cursor()
    c.execute("PRAGMA foreign_keys = ON")
    c.execute("PRAGMA synchronous=FULL")
    c.execute("PRAGMA journal_mode=WAL")


    c.execute("""CREATE TABLE IF NOT EXISTS students(
        student_id text PRIMARY KEY,
        name text 
    )""")



    c.execute("""CREATE TABLE IF NOT EXISTS sessions(
        token text PRIMARY KEY,
        start_time TEXT DEFAULT (datetime('now')),
        student_id TEXT,
        FOREIGN KEY (student_id) REFERENCES students(student_id)
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS answers(
        student_id TEXT,
        qid INTEGER,
        seq INTEGER,
        answer TEXT,
        PRIMARY KEY(student_id, qid),
        FOREIGN KEY (student_id) REFERENCES students(student_id)
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS submission(
        student_id TEXT PRIMARY KEY,
        submitted_at TEXT DEFAULT (datetime('now')),
        FOREIGN KEY (student_id) REFERENCES students(student_id)
    )""")

    c.close()

def insert_student(student):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute("INSERT INTO students VALUES (:student_id, :name)", {'student_id':student["student_id"], 'name':student["name"]})
        return c.rowcount

def insert_submission(id):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute("INSERT INTO submission (student_id) VALUES (:student_id)", {'student_id':id})
        return c.rowcount
    
def insert_session(token, student_id):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute(
            "INSERT INTO sessions (token, student_id) VALUES (:token, :student_id)", {"token": token, "student_id": student_id})
        return c.rowcount

def insert_answer(student_id, qid, answer, seq):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute("""INSERT INTO answers VALUES (:student_id, :qid, :seq, :answer)
        ON CONFLICT(student_id, qid)
        DO UPDATE SET answer = excluded.answer, seq = excluded.seq
        WHERE excluded.seq > answers.seq""", {"student_id": student_id, "qid": qid, "seq": seq,  "answer": answer })
        return c.rowcount

#update only if the new sequence number is greater than old one.
def check_submission(student_id):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute("SELECT student_id from submission WHERE student_id = :student_id", {"student_id": student_id})
        return c.fetchone()

def get_stored_answers(student_id):
    conn = get_connection()
    c = conn.cursor()
    with conn:
        c.execute("SELECT qid , seq, answer FROM answers WHERE student_id = :student_id", {"student_id": student_id})
        return c.fetchall()
        




# if __name__ == "__main__":
#     init_db()
    #insert_student({"student_id": "SP25-BSE-082", "name": "Muhammad Athar"})
    # conn = get_connection()
    # c = conn.cursor()
    # c.execute("SELECT * FROM students")
    #c.execute("SELECT * FROM sessions")
    #c.execute("SELECT * FROM answers")
    # c.execute("SELECT * FROM submission")
    # print(c.fetchall())
    

