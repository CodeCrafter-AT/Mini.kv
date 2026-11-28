from minikv import MiniKV


def main() -> None:
    with MiniKV("127.0.0.1", 6380) as db:
        db.set("name", "Arpit")
        print("name:", db.get("name"))
        print("visits:", db.incr("visits"))
        db.expire("name", 60)
        print("ttl(name):", db.ttl("name"))
        db.delete("name")


if __name__ == "__main__":
    main()
