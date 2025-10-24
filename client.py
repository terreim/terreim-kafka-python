import socket
import binascii

def send_request():

    hex_string = "0000007b0000000b04b6313a000c6b61666b612d7465737465720000ffff00007530020a626c7565626572727902000003bb4a00000000000000000000003d000000000272bc4ab000000000000000000191e05b6d8b00000191e05b6d8b00000000000000000000000000000000000116000000010a6d616e676f00000000"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()