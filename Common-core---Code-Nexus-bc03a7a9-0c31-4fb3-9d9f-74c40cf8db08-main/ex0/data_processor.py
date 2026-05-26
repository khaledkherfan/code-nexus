from abc import ABC, abstractmethod
from typing import Any
#   , List, Union


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.result: list[str] = []
        self.count: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        rank = self.count - len(self.result)
        value = self.result.pop(0)
        return (rank, value)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if data is None:
            return False
        if isinstance(data, (int, float)):
            return True
        if not isinstance(data, list):
            return False
        if len(data) == 0:
            return False
        return all(isinstance(i, (int, float)) for i in data)

    def ingest(self, data: Any) -> None:
        try:
            if not self.validate(data):
                raise ValueError("Got exception: Improper numeric data")
            if isinstance(data, list):
                for i in data:
                    self.result.append(str(i))
                    self.count += 1
            else:
                self.result.append(str(data))
                self.count += 1
        except ValueError as e:
            print(e)
        except TypeError as e:
            print(e)


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if data is None:
            return False
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(i, str) for i in data)
        return False

    def ingest(self, data: Any) -> None:
        try:
            if not self.validate(data):
                raise ValueError("Invalid Type")
            if isinstance(data, list):
                for i in data:
                    self.result.append(i)
                    self.count += 1
            else:
                self.result.append(data)
                self.count += 1
        except ValueError as e:
            print(e)


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            return all(
                isinstance(i, dict)
                and all(isinstance(k, str) and
                        isinstance(v, str) for k, v in i.items())
                for i in data
            )
        if isinstance(data, dict):
            return all(
                isinstance(k, str) and
                isinstance(v, str) for k, v in data.items()
            )
        return False

    def ingest(self, data: Any) -> None:
        try:
            if not self.validate(data):
                raise ValueError("Invalid data type")
            if isinstance(data, list):
                for i in data:
                    self.result.append(f"{i['log_level']}: {i['log_message']}")
                    self.count += 1
            else:
                self.result.append(
                    f"{data['log_level']}: {data['log_message']}"
                )
                self.count += 1
        except ValueError as e:
            print(e)


def main() -> None:
    print("Testing Numeric Processor...")
    np = NumericProcessor()
    print(f"Trying to validate input '42': {np.validate(42)}")
    print(f"Trying to validate input 'Hello': {np.validate('Hello')}")
    print(
        "Test invalid ingestion of string 'foo' "
        "without prior validation: ", end=""
    )
    np.ingest("foo")
    data = [1, 2, 3, 4, 5]
    np.ingest(data)
    print("Extracting 3 values...")
    i = 0
    for i in range(3):
        rank, value = np.output()
        print(f"Numeric value {rank}: {value}")
        i += 1
    print()
    print("Testing Text Processor...")
    tp = TextProcessor()
    print(f"Trying to validate input ’42’: {tp.validate(42)}")
    data2 = ["Hello", "Nuxes", "World"]
    tp.ingest(data2)
    print("Extracting 1 value...")
    i = 0
    rank, value = tp.output()
    print(f"Text value {rank}: {value}")
    print()
    print("Testing Log Processor...")
    lp = LogProcessor()
    print(f"Trying to validate input ’Hello’: {lp.validate('Hello')}")
    data3 = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"},
    ]
    lp.ingest(data3)
    print("Extracting 2 values...")
    i = 0
    for i in range(2):
        k, v = lp.output()
        print(f"Log entry {k}: {v}")


if __name__ == "__main__":
    main()
