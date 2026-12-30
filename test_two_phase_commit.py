import os
import tempfile
import time

from two_phase_commit import Coordinator, Participant, ParticipantServer


def start_servers(directory, vote_abort=False):
    servers = [
        ParticipantServer(
            Participant(
                f"P{i}",
                os.path.join(directory, f"p{i}.wal"),
                vote_commit=not (vote_abort and i == 2),
            )
        )
        for i in range(1, 4)
    ]
    for server in servers:
        server.start()
    time.sleep(0.02)
    return servers


def test_2pc_commit_and_wal_recovery():
    with tempfile.TemporaryDirectory() as directory:
        servers = start_servers(directory)
        try:
            decision, results = Coordinator([s.address for s in servers]).transact()
            assert decision == "GLOBAL_COMMIT"
            assert all(result["state"] == "GLOBAL_COMMIT" for result in results)
            recovered = Participant("P1", os.path.join(directory, "p1.wal"))
            assert recovered.state == "GLOBAL_COMMIT"
            assert recovered.wal.replay()[-2:] == ["VOTE_COMMIT", "GLOBAL_COMMIT"]
        finally:
            for server in servers:
                server.stop()


def test_vote_abort_causes_global_abort_and_wal_record():
    with tempfile.TemporaryDirectory() as directory:
        servers = start_servers(directory, vote_abort=True)
        try:
            decision, results = Coordinator([s.address for s in servers]).transact()
            assert decision == "GLOBAL_ABORT"
            assert all(result["state"] == "GLOBAL_ABORT" for result in results)
            assert "VOTE_ABORT" in Participant("P2", os.path.join(directory, "p2.wal")).wal.replay()
        finally:
            for server in servers:
                server.stop()
