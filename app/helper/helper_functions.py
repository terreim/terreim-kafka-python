import uuid

class Helper():
    def __init__(self, data):
        self.data = data
        self.offset = 0
        # self.encode_offset = 0

    # --- Read ---
    def _read_bytes(self, length: int) -> bytes:
        val = self.data[self.offset:self.offset+length]
        self.offset += length
        return val
    
    def _read_array(self, count: int, element_reader) -> list:
        return [element_reader() for _ in range(count)]
    
    def _read_varint(self) -> int:
        val = int.from_bytes(self._read_bytes(1), "big")
        return val
        
    def _read_int16(self) -> int: # 2 bytes
        val = int.from_bytes(self._read_bytes(2), "big")
        return val

    def _read_int32(self) -> int: # 4 bytes
        val = int.from_bytes(self._read_bytes(4), "big")
        return val

    def _read_string(self, length: int, encoding: str = "utf-8") -> str:
        if length == -1: return None
        raw = self._read_bytes(length)
        return raw.decode(encoding)

    def _read_uuid(self) -> str:
        raw = self._read_bytes(16)
        return str(uuid.UUID(bytes=raw))
    
    
    # --- Encode ---
    def _encode_bytes(self, int_data: int, byte_size: int) -> bytes:
        bytes_data = int.to_bytes(int_data, byte_size, "big")
        # self.encode_offset += byte_size
        return bytes_data

    def _encode_varint(self, int_data: int) -> bytes:
        bytes_data = self._encode_bytes(int_data, 1)
        return bytes_data
        
    def _encode_int16(self, int_data: int) -> bytes: # 2 bytes
        bytes_data = self._encode_bytes(int_data, 2)
        return bytes_data

    def _encode_int32(self, int_data: int) -> bytes: # 4 bytes
        bytes_data = self._encode_bytes(int_data, 4)
        return bytes_data
    
    def _encode_string(self, str_data: str, encoding: str = "utf-8") -> bytes:
        if str_data is None:
            return None
        bytes_data = str_data.encode(encoding)
        # self.encode_offset += len(bytes_data)
        return bytes_data
    
    def _encode_boolean(self, bool_data: bool, byte_size: int) -> bytes:
        bytes_data = bool.to_bytes(bool_data, byte_size, "big")
        # self.encode_offset += byte_size
        return bytes_data