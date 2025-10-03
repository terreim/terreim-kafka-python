import socket
import binascii

def send_request():

    hex_string = "00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(response.hex())

if __name__ == "__main__":
    send_request()