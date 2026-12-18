import argparse
import asyncio
import uuid

import protocol

VERSION = 1
SERVER_HEADER = 13
MAX_RESPONSE = 8 * 1024 * 1024
NETWORK_ERRORS = (OSError, asyncio.IncompleteReadError)


class VirtualStudent:
    def __init__(self, student_id, name, host, port=5050,
                 source_ip=None, timeout=5.0):
        self.student_id = student_id
        self.name = name
        self.host = host
        self.port = port
        self.source_ip = source_ip
        self.timeout = timeout

        self.reader = None
        self.writer = None
        self.token = "abcd123" 
        self.seq = 0
        self.last_acked_seq = 0
        self.pending = {}       
        self.saved = {}
        self.paper = None
        self.time_remaining = None
        self.exam_ended = False

    def next_seq(self):
        self.seq += 1
        return self.seq

    async def connect(self):
        local_addr = (self.source_ip, 0) if self.source_ip else None
        self.reader, self.writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port, local_addr=local_addr),
            timeout=self.timeout
        )

    async def close(self):
        if self.writer is not None:
            self.writer.close()
            try:
                await asyncio.wait_for(self.writer.wait_closed(), self.timeout)
            except NETWORK_ERRORS:
                pass
        self.reader = self.writer = None


    async def login(self):
        await self.connect()
        data = await self.send_request(
            protocol.LOGIN,
            protocol.pack_login_body(self.student_id, self.name),
            self.next_seq(),
            (protocol.OK_ACK,)
        )
        token = data["token"]
        if not isinstance(token, str) or len(token) != 7 or not token.isascii():
            raise RuntimeError("Invalid session token")
        self.token = token
        print(f"{self.student_id}: logged in")



    async def send_request(self, msg_type, body, seq, accepted_codes):
        """One request/response at a time on this student's connection."""
        async def exchange():
            header = protocol.pack_header(
                VERSION, len(body), msg_type, seq, self.token
            )
            self.writer.write(header + body)
            await self.writer.drain()

            raw_header = await self.reader.readexactly(SERVER_HEADER)
            response = protocol.get_server_header(raw_header)
            if response["version"] != VERSION or response["seq"] != seq:
                raise RuntimeError("Invalid response header")
            if response["length"] > MAX_RESPONSE:
                raise RuntimeError("Response is too large")

            raw_body = await self.reader.readexactly(response["length"])
            data = protocol.unpack_body(raw_body)

            if response["msg_type"] not in accepted_codes:
                raise RuntimeError(
                    f"Request {msg_type}, seq {seq}: "
                    f"server returned code {response['msg_type']}"
                )

            self.last_acked_seq = max(self.last_acked_seq, seq)
            return data

        return await asyncio.wait_for(exchange(), timeout=self.timeout)

    async def resume(self):
        await self.connect()
        data = await self.send_request(
            protocol.RESUME,
            protocol.pack_resume_body(self.last_acked_seq),
            self.next_seq(),
            (protocol.OK_ACK,)
        )

        # The current server returns [qid, seq, answer] for each saved row.
        held = {
            qid: (seq, answer)
            for qid, seq, answer in data["sequence_held"]
        }

        # An acknowledged answer must survive reconnection.
        for qid, saved_value in self.saved.items():
            if held.get(qid) == saved_value:
                continue
            newer_pending = any(
                qid == pending_qid and held.get(qid) == (seq, answer)
                for seq, (pending_qid, answer) in self.pending.items()
            )
            if not newer_pending:
                raise RuntimeError(f"Previously saved question {qid} is missing or changed")

        for seq, (qid, answer) in sorted(self.pending.items()):
            if held.get(qid) == (seq, answer):
                # The SAVE committed before the connection failed.
                self.saved[qid] = (seq, answer)
                del self.pending[seq]
            elif qid in held and held[qid][0] >= seq:
                # With one outstanding operation, this is an unexpected conflict.
                raise RuntimeError(f"Conflicting saved answer for question {qid}")
            else:
                # The SAVE did not commit: resend with its ORIGINAL seq.
                await self.send_pending_save(seq)

        print(f"{self.student_id}: resumed session")
    
    async def send_pending_save(self, seq):
        qid, answer = self.pending[seq]
        await self.send_request(
            protocol.SAVE, protocol.pack_save_body(qid, answer), seq,
            (protocol.OK_ACK, protocol.DUPLICATE_ANSWER_ACK)
        )
        self.saved[qid] = (seq, answer)
        del self.pending[seq]

    async def save(self, qid, answer):
        seq = self.next_seq()
        self.pending[seq] = (qid, answer)  # Record BEFORE transmission.
        try:
            await self.send_pending_save(seq)
        except NETWORK_ERRORS:
            # The server may have committed the SAVE before the ACK was lost.
            await self.recover()
        print(f"{self.student_id}: question {qid}, seq {seq} confirmed")

    async def recover(self):
        # Bounded retries; never create another session by logging in again.
        for delay in (0, 1, 2):
            await self.close()
            await asyncio.sleep(delay)
            try:
                await self.resume()
                return
            except NETWORK_ERRORS:
                continue
        await self.close()
        raise ConnectionError("Could not recover the session")

    async def disconnect(self):
        # Graceful application-level disconnect for initial testing.
        await self.send_request(
            protocol.DISCONNECT, b"", self.next_seq(), (protocol.OK_ACK,)
        )
        await self.close()

    async def submit(self):
        seq = self.next_seq()
        final_count = len(self.saved)
        body = protocol.pack_submit_body(final_count)
        codes = (protocol.OK_ACK, protocol.DUPLICATE_ANSWER_ACK)
        try:
            data = await self.send_request(protocol.SUBMIT, body, seq, codes)
        except NETWORK_ERRORS:
            await self.recover()
            # Reuse the same submission sequence number and body.
            data = await self.send_request(protocol.SUBMIT, body, seq, codes)
        if data["num_saves_held"] != final_count:
            raise RuntimeError("Submission answer count does not match")
        print(f"{self.student_id}: submitted")

    async def get_paper(self):

        data = await self.send_request(
            protocol.GET_PAPER,
            b"",
            self.next_seq(),
            (protocol.ACK,)
        )

        self.paper = data["paper"]

        self.time_remaining = data["time_remaining"]

        print(f"{self.student_id}: paper received")

        return self.paper

    async def heartbeat(self):

        data = await self.send_request(
            protocol.HEARTBEAT,
            b"",
            self.next_seq(),
            (protocol.OK_ACK,)
        )

        self.time_remaining = data["time_remaining"]
        self.exam_ended = data["ended"]

        print(
            f"{self.student_id}: Heartbeat acknowledged, "
            f"remaining time: {self.time_remaining:.2f}s"
        )

        return data

async def simulate_student(student):

    try:
        await student.login()
        await student.get_paper()
        await student.heartbeat()
        if student.exam_ended:
            await student.submit()
            return
        
        await student.save(1, "A")
        await student.disconnect()
        await asyncio.sleep(1)
        await student.recover()
        await student.heartbeat()
        if not student.exam_ended:
            await student.save(2, "C")
        await student.submit()

    finally:
        await student.close()

async def main():

    parser = argparse.ArgumentParser(
        description="Online Exam Load Generator"
    )

    parser.add_argument(
        "--host",
        default="127.0.0.1"
    )

    parser.add_argument(
        "--port",
        type=int,
        default=5050
    )

    parser.add_argument(
        "--clients",
        type=int,
        default=10
    )

    parser.add_argument(
        "--source-ip",
        default=None
    )

    args = parser.parse_args()

    if args.clients < 1:
        parser.error("Number of clients must be positive")

    run_id = uuid.uuid4().hex[:8]

    students = []
    tasks = []

    for i in range(1, args.clients + 1):

        student = VirtualStudent(
            student_id=f"ST-{run_id}-{i:04d}",
            name=f"Student {i}",
            host=args.host,
            port=args.port,
            source_ip=args.source_ip
        )

        students.append(student)
        tasks.append(simulate_student(student))

    results = await asyncio.gather(
        *tasks,
        return_exceptions=True
    )

    successful = 0
    failed = 0

    for student, result in zip(students, results):

        if isinstance(result, BaseException):

            failed += 1

            print(
                f"{student.student_id} failed: {result}"
            )

        else:
            successful += 1

    print("\n========== RESULTS ==========")

    print(f"Total students: {args.clients}")
    print(f"Successful students: {successful}")
    print(f"Failed students: {failed}")


if __name__ == "__main__":
    asyncio.run(main())
