import socket
import binascii

def send_request():
    hex_string = "0000007b0000000b3459a1e9000c6b61666b612d7465737465720000ffff0000753002066d616e676f02000000004e00000000000000000000004100000000023d5e3c6100000000000000000191e05b6d8b00000191e05b6d8b0000000000000000000000000000000000011e000000011270696e656170706c6500000000"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()