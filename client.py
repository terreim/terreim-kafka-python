import socket
import binascii

def send_request():
    hex_string = "000000760000000b7f44d3a0000c6b61666b612d7465737465720000ffff0000753002057065617202000000004a00000000000000000000003d0000000002a437a6ee00000000000000000191e05b6d8b00000191e05b6d8b00000000000000000000000000000000000116000000010a6170706c6500000000"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()