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
    
    def _read_varint(self) -> int: # I'm stoopid
        result = 0
        shift = 0
        while True:
            byte = self._read_bytes(1)[0]
            result |= (byte & 0x7F) << shift
            if (byte & 0x80) == 0:
                break
            shift += 7
        return result

    def _read_signed_varint(self) -> int:
        unsigned = self._read_varint()
        return (unsigned >> 1) ^ -(unsigned & 1)
    
    def _read_int8(self) -> int: # 1 bytes
        val = int.from_bytes(self._read_bytes(1), "big", signed=True)
        return val

    def _read_int16(self) -> int: # 2 bytes
        val = int.from_bytes(self._read_bytes(2), "big", signed=True)
        return val

    def _read_int32(self) -> int: # 4 bytes
        val = int.from_bytes(self._read_bytes(4), "big", signed=True)
        return val
    
    def _read_int64(self) -> int: # 8 bytes
        val = int.from_bytes(self._read_bytes(8), "big", signed=True)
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
        if int_data < 0:
            int_data = (1 << (byte_size * 8)) + int_data
        bytes_data = int.to_bytes(int_data, byte_size, "big", signed=False)
        return bytes_data

    def _encode_varint(self, value: int) -> bytes:
        result = bytearray()
        while value > 0x7F:
            result.append((value & 0x7F) | 0x80)
            value >>= 7
        result.append(value & 0x7F)
        return bytes(result)
    
    def _encode_signed_varint(self, value: int) -> bytes:
        zigzag = (value << 1) ^ (value >> 63) if value < 0 else value << 1
        return self._encode_varint(zigzag)
    
    def _encode_int8(self, int_data: int) -> bytes: # 1 bytes
        bytes_data = self._encode_bytes(int_data, 1)
        return bytes_data
        
    def _encode_int16(self, int_data: int) -> bytes: # 2 bytes
        bytes_data = self._encode_bytes(int_data, 2)
        return bytes_data

    def _encode_int32(self, int_data: int) -> bytes: # 4 bytes
        bytes_data = self._encode_bytes(int_data, 4)
        return bytes_data
    
    def _encode_int64(self, int_data: int) -> bytes: # 8 bytes
        bytes_data = self._encode_bytes(int_data, 8)
        return bytes_data
    
    def _encode_string(self, str_data: str, encoding: str = "utf-8") -> bytes:
        if str_data is None:
            return None
        bytes_data = str_data.encode(encoding)
        # self.encode_offset += len(bytes_data)
        return bytes_data
    
    def _encode_boolean(self, bool_data: bool, byte_size: int) -> bytes:
        bytes_data = bool.to_bytes(bool_data, byte_size, "big")
        return bytes_data
    
    def _calculate_crc32(self, data: bytes) -> int:
        crc = 0xFFFFFFFF
        for byte in data:
            crc ^= byte
            for _ in range(8):
                if crc & 1:
                    crc = (crc >> 1) ^ 0x82F63B78
                else:
                    crc >>= 1
        
        return crc ^ 0xFFFFFFFF