import json
import os
import socket
import threading


class WAL:
    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)

    def append(self, state):
        with open(self.path, "a", encoding="utf-8") as log:
            log.write(json.dumps({"state": state}) + "\n")
            log.flush()
            os.fsync(log.fileno())

    def replay(self):
        if not os.path.exists(self.path):
            return []
        with open(self.path, encoding="utf-8") as log:
            return [json.loads(line)["state"] for line in log if line.strip()]


class Participant:
    FINAL_STATES = {"GLOBAL_COMMIT", "GLOBAL_ABORT"}

    def __init__(self, name, wal_path, vote_commit=True):
        self.name = name
        self.wal = WAL(wal_path)
        self.vote_commit = vote_commit
        records = self.wal.replay()
        self.state = records[-1] if records else "INIT"

    def prepare(self):
        if self.state in self.FINAL_STATES:
            return {"error": "transaction already decided"}
        self.state = "VOTE_COMMIT" if self.vote_commit else "VOTE_ABORT"
        self.wal.append(self.state)
        return {"vote": self.state}

    def decide(self, decision):
        if decision not in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
            return {"error": "invalid decision"}
        if decision == "GLOBAL_COMMIT" and self.state != "VOTE_COMMIT":
            return {"error": "participant did not vote commit"}
        self.state = decision
        self.wal.append(self.state)
        return {"state": self.state}

    def handle(self, request):
        command = request.get("command")
        if command == "PREPARE":
            return self.prepare()
        if command in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
            return self.decide(command)
        return {"error": "unknown command"}


class ParticipantServer(threading.Thread):
    def __init__(self, participant):
        super().__init__(daemon=True)
        self.participant = participant
        self.stop_event = threading.Event()
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.address = self.listener.getsockname()

    def run(self):
        with self.listener:
            while not self.stop_event.is_set():
                try:
                    connection, _ = self.listener.accept()
                except socket.timeout:
                    continue
                with connection:
                    stream = connection.makefile("rwb")
                    line = stream.readline()
                    try:
                        result = self.participant.handle(json.loads(line.decode("utf-8")))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        result = {"error": "invalid request"}
                    stream.write(json.dumps(result).encode("utf-8") + b"\n")
                    stream.flush()

    def stop(self):
        self.stop_event.set()
        self.join(timeout=1)


def rpc_call(address, request):
    with socket.create_connection(address, timeout=2) as connection:
        stream = connection.makefile("rwb")
        stream.write(json.dumps(request).encode("utf-8") + b"\n")
        stream.flush()
        return json.loads(stream.readline().decode("utf-8"))


class Coordinator:
    def __init__(self, participants):
        self.participants = list(participants)
        self.trace = []

    def transact(self):
        votes = []
        for address in self.participants:
            response = rpc_call(address, {"command": "PREPARE"})
            votes.append(response.get("vote"))
            self.trace.append(f"VOTE_REQUEST -> {address}: {response}")
        decision = (
            "GLOBAL_COMMIT"
            if len(votes) == len(self.participants) and all(vote == "VOTE_COMMIT" for vote in votes)
            else "GLOBAL_ABORT"
        )
        results = []
        for address in self.participants:
            response = rpc_call(address, {"command": decision})
            results.append(response)
            self.trace.append(f"{decision} -> {address}: {response}")
        return decision, results


if __name__ == "__main__":
    import tempfile

    with tempfile.TemporaryDirectory() as directory:
        servers = [
            ParticipantServer(Participant(f"P{i}", os.path.join(directory, f"p{i}.wal")))
            for i in range(1, 4)
        ]
        for server in servers:
            server.start()
        try:
            coordinator = Coordinator([server.address for server in servers])
            print("decision:", coordinator.transact()[0])
            print("\n".join(coordinator.trace))
        finally:
            for server in servers:
                server.stop()
