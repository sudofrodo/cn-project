#ai generated code (claude)
import threading
import time
from datetime import datetime, timedelta
import sqlite3


def open_db():
    return sqlite3.connect("clock.db", isolation_level=None)

def init_db():
    conn = open_db()
    c = conn.cursor()
    c.execute("PRAGMA journal_mode = WAL")
    c.execute("PRAGMA synchronous = NORMAL")

    table_query = """
    CREATE TABLE IF NOT EXISTS exam_clock (
        id                   INTEGER PRIMARY KEY CHECK (id = 1),
        state                TEXT NOT NULL DEFAULT 'NOT_STARTED'
                             CHECK (state IN ('NOT_STARTED','RUNNING','ENDED')),
        duration             REAL,
        elapsed              REAL NOT NULL DEFAULT 0,
        last_checkpoint_wall REAL)"""
    c.execute(table_query)
    c.execute("INSERT OR IGNORE INTO exam_clock (id) VALUES (1)")
    conn.close()

class Countdown:
  def __init__(self, duration, on_finish=None):
    self.duration = duration
    self.on_finish = on_finish    

    self._end_time = None         # monotonic time when the countdown ends
    self._timer = None
    self._running = False
    self._lock = threading.Lock()

  def start(self, elapsed=0.0):
    """Start, or resume after a crash by passing the saved elapsed seconds."""
    with self._lock:
      if self._running:
        return
      self._running = True
      left = max(0.0, self.duration - elapsed)
      self._end_time = time.monotonic() + left
      self._timer = threading.Timer(left, self._finish)
      self._timer.daemon = True
      self._timer.start()

  def remaining(self):
    return self.remaining_at(time.monotonic())

  def remaining_at(self, timestamp):
    with self._lock:
      if self._end_time is None:
        return float(self.duration)
      return max(0.0, self._end_time - timestamp)

  def is_started(self):
    with self._lock:
      return self._end_time is not None

  def is_ended_at(self, timestamp=None):
    if timestamp is None:
      timestamp = time.monotonic()
    with self._lock:
      return self._end_time is not None and timestamp >= self._end_time

  def accepts_submit_at(self, timestamp, grace_seconds):
    with self._lock:
      return (
        self._end_time is not None
        and timestamp <= self._end_time + grace_seconds
      )

  def elapsed(self):
    """Seconds used so far. Save this to clock.db every second."""
    return self.duration - self.remaining()

  def is_running(self):
    with self._lock:
      return self._running

  def _finish(self):
    with self._lock:
      if not self._running:     # stop() won the race
        return
      self._running = False
    # callback runs outside the lock
    if self.on_finish:
      try:
        self.on_finish()
      except Exception as e:
        print(f"Countdown on_finish error: {e}")

  def stop(self):
    with self._lock:
      self._running = False
      if self._timer:
        self._timer.cancel()

def boot(duration):
    init_db()
    conn = open_db()
    c = conn.cursor()

    query = "SELECT state, duration, elapsed, last_checkpoint_wall FROM exam_clock WHERE id = :id"
    try:
        c.execute(query, {"id": 1})
    except sqlite3.OperationalError as error:
        conn.close()
        if "no such table: exam_clock" in str(error):
            return None
        raise
    row = c.fetchone()
    if row is None:
        conn.close()
        return None
    state, saved_duration, elapsed, last_wall = row

    now = time.time()
    if state == "ENDED":
        timer = Countdown(saved_duration or duration)
        timer._end_time = time.monotonic() - max(0.0, now - last_wall)
        conn.close()
        return timer

    if state == "NOT_STARTED":
        query = """
        UPDATE exam_clock
           SET state = 'RUNNING', duration = :duration, elapsed = 0, last_checkpoint_wall = :wall
         WHERE id = 1 AND state = 'NOT_STARTED'
        """
        c.execute(query, {"duration": duration, "wall": now})
        saved_duration, elapsed = duration, 0.0
    else:
        downtime = now - last_wall            # for the log only, never used for the exam time
        print(f"Recovered: elapsed={elapsed:.1f}s, observed downtime={downtime:.1f}s")

    timer = Countdown(saved_duration, on_finish=lambda: mark_ended(saved_duration))
    timer.start(elapsed=elapsed)
    conn.close()
    threading.Thread(target=checkpoint_loop, args=(timer,), daemon=True).start()
    return timer

def checkpoint_loop(timer):
    conn = open_db()                          
    c = conn.cursor()
    query = """
    UPDATE exam_clock
       SET elapsed = :elapsed, last_checkpoint_wall = :wall
     WHERE id = 1 AND state = 'RUNNING'
    """
    while timer.is_running():
        c.execute(query, {"elapsed": timer.elapsed(), "wall": time.time()})
        time.sleep(1.0)

def mark_ended(duration):
    conn = open_db()                         
    c = conn.cursor()
    query = """
    UPDATE exam_clock
       SET state = 'ENDED', elapsed = :duration, last_checkpoint_wall = :wall
     WHERE id = 1
    """
    c.execute(query, {"duration": duration, "wall": time.time()})
    conn.close()


