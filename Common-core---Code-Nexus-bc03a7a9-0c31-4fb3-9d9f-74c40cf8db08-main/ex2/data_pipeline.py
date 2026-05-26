from abc import ABC, abstractmethod
from typing import Any, Union, Protocol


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

    @abstractmethod
    def name(self) -> str:
        pass


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None: ...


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

    def ingest(self, data: Union[int, float, list[Union[int, float]]]) -> None:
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

    def name(self) -> str:
        return "Numeric Processor"


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if data is None:
            return False
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(i, str) for i in data)
        return False

    def ingest(self, data: Union[str, list[str]]) -> None:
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

    def name(self) -> str:
        return "Text Processor"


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

    def ingest(self, data: dict | list[dict[str, str]]) -> None:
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

    def name(self) -> str:
        return "Log Processor"


class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for data in stream:
            handled = False
            for processor in self.processors:
                if processor.validate(data):
                    processor.ingest(data)
                    handled = True
                    break
            if not handled:
                print(
                    "DataStream error - Can't "
                    f"process element in stream: {data}"
                )

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if len(self.processors) <= 0:
            print("No processor found, no data\n")
            return
        for processor in self.processors:
            print(
                f"{processor.name()}: total {processor.count} items "
                f"processed, remaining {len(processor.result)} on processor"
            )
        print()

    def output_pipeline(
            self, nb: int, plugin: ExportPlugin
    ) -> None:
        for processor in self.processors:
            collected: list[tuple[int, str]] = []
            for _ in range(nb):
                try:
                    collected.append(processor.output())
                except IndexError:
                    break
            plugin.process_output(collected)


class CSVExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("CSV Output:")
        print(",".join(v for _, v in data))


class JSONExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("JSON Output:")
        print("{" + ", ".join(f'"item_{k}": "{v}"' for k, v in data) + "}")


def main() -> None:
    print("=== Code Nexus- Data Pipeline ===")
    print()
    print("Initialize Data Stream...")
    data_stream = DataStream()
    print()
    data_stream.print_processors_stats()
    print("Registering Processors")
    NP = NumericProcessor()
    TP = TextProcessor()
    LP = LogProcessor()
    data_stream.register_processor(NP)
    data_stream.register_processor(TP)
    data_stream.register_processor(LP)
    print()
    data = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {
                "log_level": "WARNING",
                "log_message": "Telnet access! Use ssh instead"
            },
            {"log_level": "INFO", "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"Send first batch of data on stream: {data}")
    print()
    data_stream.process_stream(data)
    data_stream.print_processors_stats()

    print("Send 3 processed data from each processor to a CSV plugin:")
    CSV = CSVExportPlugin()
    data_stream.output_pipeline(3, CSV)
    print()
    data_stream.print_processors_stats()

    data2 = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {"log_level": "ERROR", "log_message": "500 server crash"},
            {
                "log_level": "NOTICE",
                "log_message": "Certificate expires in 10 days"
            },
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]
    print()
    data_stream.process_stream(data2)
    data_stream.print_processors_stats()

    JSON = JSONExportPlugin()
    data_stream.output_pipeline(5, JSON)
    print()
    data_stream.print_processors_stats()


if __name__ == "__main__":
    main()
