from umqtt import MQTTClient
import utime
import net
import dataCall
import usocket

from umqtt import MQTTClient  # Make sure to use this import

# AWS IoT Configuration
CLIENT_ID = 'EC200UCNAA'
AWS_ENDPOINT = 'a2olsjj8eqknau-ats.iot.us-east-1.amazonaws.com'
PORT = 8883
KEEPALIVE = 60

# Topics
TOPIC = b'aws/things/EC200UCNAA/shadow'  # Using bytes for topic
PUBLISH_TOPIC = TOPIC + b'/update'
SUBSCRIBE_TOPIC = TOPIC + b'/update/accepted'

# Certificate paths
CERT_FILE = '/usr/certificate.pem.crt'
KEY_FILE = '/usr/private.pem.key'
CA_FILE = '/usr/AmazonRootCA3.pem'

# MQTT Configuration
CLEAN_SESSION = True
QOS = 1

# Callback for received messages
def sub_callback(topic, msg):
    """Callback for received messages"""
    try:
        topic_str = topic.decode('utf-8') if isinstance(topic, bytes) else str(topic)
        msg_str = msg.decode('utf-8') if isinstance(msg, bytes) else str(msg)
        print("Received message:")
        print("Topic:", topic_str)
        print("Message:", msg_str)
    except Exception as e:
        print("Error in callback:", e)

# Initialize network
def init_network():
    print("Checking network...")
    
    # Check signal strength first
    try:
        signal = net.getSignal()
        print("Signal strength:", signal)
        # Check first value in first list for signal strength
        if signal[0][0] < 10:  # Very weak signal
            print("Warning: Signal strength is very low")
    except Exception as e:
        print("Failed to get signal strength:", e)
    
    # Wait for network registration (up to 60 seconds)
    for i in range(60):
        try:
            net_state = net.getState()
            if net_state != -1 and net_state[1][0] == 1:
                print("Network registered!")
                
                # Get cell information
                try:
                    cell_info = net.getCellInfo()
                    print("Cell info:", cell_info)
                except Exception as e:
                    print("Failed to get cell info:", e)
                
                break
        except Exception as e:
            print("Error checking network state:", e)
        print("Waiting for network... ({}/60)".format(i+1))
        utime.sleep(1)
    else:
        print("Network registration timeout!")
        return False
    
    # Get PDP context info
    print("Checking data connection...")
    profile_id = 1
    ip_type = 0  # 0=IPv4, 1=IPv6
    
    # Get data call info
    try:
        info = dataCall.getInfo(profile_id, ip_type)
        print("Data call info:", info)
        
        if info != -1 and info[2][0] != '0.0.0.0':
            print("Data call already active!")
            print("IP Address:", info[2][0])
            
            # Verify internet connectivity
            try:
                s = usocket.socket()
                s.connect(("8.8.8.8", 53))
                print("Internet connectivity verified!")
                s.close()
            except Exception as e:
                print("Warning: Internet connectivity test failed:", e)
            
            return True
        
        # Activate data call if not active
        print("Activating data call...")
        ret = dataCall.activate(profile_id)
        
        if ret == 0:
            print("Data call activated!")
            utime.sleep(2)
            
            # Verify activation
            info = dataCall.getInfo(profile_id, ip_type)
            if info != -1:
                print("IP Address:", info[2][0])
                return True
        else:
            print("Data call activation failed! Error:", ret)
            return False
            
    except Exception as e:
        print("Error during data call setup:", e)
        return False

# Main function
def connect_mqtt():
    """Create and connect MQTT client with SSL"""
    try:
        print("Reading certificates...")
        with open(CERT_FILE, 'r') as f:
            cert_data = f.read()
        with open(KEY_FILE, 'r') as f:
            key_data = f.read()
        with open(CA_FILE, 'r') as f:
            ca_data = f.read()
            
        print("Creating MQTT client...")
        # Create the client object
        client = MQTTClient(
            CLIENT_ID,
            AWS_ENDPOINT,
            PORT,
            cert_data,
            key_data,
            ca_data
        )
        
        print("Connecting to AWS IoT...")
        client.connect(clean_session=True)
        print("Connected!")
        return client
        
    except Exception as e:
        print("Error in connect_mqtt:", e)
        return None
        
        print("Setting callback...")
        client.set_callback(sub_callback)
        
        print("Connecting to AWS IoT...")
        client.connect(clean_session=CLEAN_SESSION)
        print("Connected successfully!")
        return client
        
    except Exception as e:
        print("Error setting up MQTT:", e)
        return None

def main():
    print("="*40)
    print("EC200U AWS IoT - Shadow Update")
    print("="*40)
    
    # Initialize network
    if not init_network():
        print("Network initialization failed. Exiting.")
        return
    
    print("Waiting for network stability...")
    utime.sleep(2)
    
    # Test DNS resolution and connectivity
    # Create MQTT client
    client = connect_mqtt()
    if not client:
        print("Failed to create MQTT client. Exiting.")
        return
        
    try:
        # Subscribe to topic
        print("Subscribing to topic:", SUBSCRIBE_TOPIC)
        client.subscribe(SUBSCRIBE_TOPIC, qos=QOS)
        print("Subscribed!")
        
        # Send messages
        counter = 1
        print("\nStarting to send messages...")
        print("-"*40)
        
        while True:
            try:
                # Create message
                message = {
                    "state": {
                        "reported": {
                            "device_id": CLIENT_ID,
                            "counter": counter,
                            "timestamp": utime.time()
                        }
                    }
                }
                
                # Convert to string
                msg_str = str(message)
                
                # Publish
                print("Publishing message #{}...".format(counter))
                client.publish(PUBLISH_TOPIC, msg_str.encode(), qos=QOS)
                print("Message sent!")
                
                # Check for incoming messages
                client.check_msg()
                
                counter += 1
                utime.sleep(5)
                
            except Exception as e:
                print("Error in message loop:", e)
                try:
                    print("Attempting to reconnect...")
                    client.connect(clean_session=True)
                    client.subscribe(SUBSCRIBE_TOPIC, qos=QOS)
                    print("Reconnected!")
                except:
                    print("Reconnection failed")
                    return
                    
    except Exception as e:
        print("Error in main loop:", e)
    finally:
        try:
            client.disconnect()
        except:
            pass# Run the program
if __name__ == "__main__":
    main()