# Two-phase commit simulator

The coordinator and three participant servers exchange newline-delimited JSON over TCP sockets. A participant synchronously appends and `fsync`s every vote and final decision to its WAL before replying. Any abort vote causes a global abort; only unanimous commit votes cause a global commit. WAL replay restores a participant's last durable state after restart. 2PC can block while a participant is uncertain about the coordinator's decision.

Run `python two_phase_commit.py`; install pytest with `python -m pip install -r requirements.txt` and run `python -m pytest -q`.
