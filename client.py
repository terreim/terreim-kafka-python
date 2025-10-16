import socket
import binascii

def send_request():

    hex_string = "000000300001001034287c5a000c6b61666b612d74657374657200000001f4000000017fffffff00000000000000000001010100"
    binary_data = binascii.unhexlify(hex_string)
  
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect(("localhost", 9092))
        s.sendall(binary_data)
        response = s.recv(1024)
    
    print("Received response:")
    print(' '.join(f'{byte:02x}' for byte in response))

if __name__ == "__main__":
    send_request()