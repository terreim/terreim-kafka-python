import socket
import binascii

def send_request():
    hex_string = "0000007b0000000b6c86fcd0000c6b61666b612d7465737465720000ffff0000753002066170706c6502000000004e0000000000000000000000410000000002bde74b9300000000000000000191e05b6d8b00000191e05b6d8b0000000000000000000000000000000000011e0000000112626c7565626572727900000000"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()