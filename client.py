import socket
import binascii

def send_request():

    hex_string = "00000063000100106cb2e03a000c6b61666b612d74657374657200000001f4000000017fffffff0000000000000000000271a59a5189684f8b937ed7d0bd46d9a40200000000ffffffff0000000000000000ffffffffffffffffffffffff7fffffff0000010100"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()