import time
import json
import random
import threading
import serial
import serial.tools.list_ports
import sys
import math
from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO
from flask_cors import CORS

# --- App and SocketIO Initialization ---
app = Flask(__name__)
app.config['SECRET_KEY'] = 'betaone_digital_stethoscope_2024'
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

# --- Global State Management ---
thread = None
thread_lock = threading.Lock()
serial_connection = None
latest_data = {"waveforms": {}, "heatmap": {}}

def generate_waveform(raw_value):
    """Generates a waveform based on a raw integer value from ADC."""
    points = []
    # Convert raw ADC value to amplitude
    amplitude = min(abs(raw_value) / 2000.0, 1.0)
    
    for i in range(100):
        # Create a more realistic waveform with harmonics
        base_freq = 0.3 + (amplitude * 0.7)
        sine_wave = math.sin(i * base_freq) * amplitude * 0.8
        harmonic1 = math.sin(i * base_freq * 2) * amplitude * 0.3
        harmonic2 = math.sin(i * base_freq * 3) * amplitude * 0.1
        noise = (random.random() - 0.5) * 0.15 * amplitude
        points.append(round(sine_wave + harmonic1 + harmonic2 + noise, 4))
    return points

def background_data_thread():
    """Main background thread to handle data from hardware or simulation."""
    print("Background thread started.")
    global latest_data
    is_simulated = not (serial_connection and hasattr(serial_connection, 'is_open') and serial_connection.is_open)

    while serial_connection is not None:
        try:
            if is_simulated:
                # Generate simulated data
                raw_values = [random.randint(-1000, 1000) for _ in range(8)]
                heatmap_values = [min(abs(val) / 2000.0, 1.0) for val in raw_values]
                waveform_data = [generate_waveform(val) for val in raw_values]
                
                data_packet = {
                    'waveforms': {f'mic_{i+1}': waveform_data[i] for i in range(8)},
                    'heatmap': {f'mic_{i+1}': heatmap_values[i] for i in range(8)}
                }
                latest_data = data_packet
                socketio.emit('update_data', json.dumps(data_packet))
                socketio.emit('serial_data', {'data': f"SIM: {raw_values}"})
                time.sleep(0.1)
                
            else:
                # Read from hardware
                if serial_connection.in_waiting > 0:
                    try:
                        # Read a line from serial
                        line = serial_connection.readline().decode('utf-8').strip()
                        
                        if line:
                            socketio.emit('serial_data', {'data': f"RX: {line}"})
                            
                            # Parse tab-separated values
                            parts = line.split('\t')
                            
                            if len(parts) == 8:
                                try:
                                    raw_mic_values = [int(p) for p in parts]
                                    
                                    # Convert to heatmap values (0-1)
                                    heatmap_values = [min(abs(val) / 2000.0, 1.0) for val in raw_mic_values]
                                    # Generate waveforms for each mic
                                    waveform_data = [generate_waveform(val) for val in raw_mic_values]
                                    
                                    # Create data packet for frontend
                                    data_packet = {
                                        'waveforms': {f'mic_{i+1}': waveform_data[i] for i in range(8)},
                                        'heatmap': {f'mic_{i+1}': heatmap_values[i] for i in range(8)}
                                    }
                                    latest_data = data_packet
                                    socketio.emit('update_data', json.dumps(data_packet))
                                    
                                except ValueError as e:
                                    socketio.emit('serial_data', {'data': f"ERROR: Could not convert to integers: {e}"})
                            else:
                                socketio.emit('serial_data', {'data': f"ERROR: Expected 8 values, got {len(parts)}: {parts}"})
                    
                    except UnicodeDecodeError:
                        # Handle binary data
                        line = serial_connection.readline()
                        hex_data = line.hex()
                        socketio.emit('serial_data', {'data': f"RX Binary: {hex_data}"})
                    except Exception as e:
                        socketio.emit('serial_data', {'data': f"ERROR: {e}"})
                else:
                    time.sleep(0.01)

        except Exception as e:
            print(f"A critical error occurred: {e}")
            socketio.emit('serial_data', {'data': f"ERROR: Connection lost. {e}"})
            break
    
    print("Background thread stopped.")

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/ports')
def get_serial_ports():
    try:
        ports = serial.tools.list_ports.comports()
        port_list = [{'port': p.device, 'description': p.description} for p in ports]
    except Exception as e:
        print(f"Could not list serial ports: {e}")
        port_list = []
    port_list.append({'port': 'SIMULATED', 'description': 'Run in Simulation Mode'})
    return jsonify({'ports': port_list})

@app.route('/api/latest_data')
def get_latest_data():
    """Endpoint to get the latest data (for debugging)"""
    return jsonify(latest_data)

@socketio.on('connect')
def handle_connect():
    print('Client connected')

@socketio.on('connect_port')
def handle_connect_port(data):
    global thread, serial_connection
    port = data.get('port')
    
    if serial_connection:
        handle_disconnect_port()
        time.sleep(0.5)

    if port == 'SIMULATED':
        serial_connection = object()
        socketio.emit('connection_status', {'status': 'connected', 'port': 'SIMULATED'})
        print("Running in simulation mode")
    else:
        try:
            serial_connection = serial.Serial(
                port=port, 
                baudrate=115200, 
                timeout=1,
                bytesize=serial.EIGHTBITS,
                parity=serial.PARITY_NONE,
                stopbits=serial.STOPBITS_ONE
            )
            # Clear any buffered data
            serial_connection.reset_input_buffer()
            serial_connection.reset_output_buffer()
            time.sleep(2)  # Wait for connection to stabilize
            socketio.emit('connection_status', {'status': 'connected', 'port': port})
            print(f"Successfully connected to port: {port}")
        except serial.SerialException as e:
            serial_connection = None
            socketio.emit('connection_status', {'status': 'failed', 'port': port, 'error': str(e)})
            print(f"Failed to connect to {port}: {e}")
            return

    with thread_lock:
        if thread is None or not thread.is_alive():
            thread = socketio.start_background_task(target=background_data_thread)

@socketio.on('disconnect_port')
def handle_disconnect_port():
    global serial_connection
    temp_conn = serial_connection
    serial_connection = None 

    if temp_conn and hasattr(temp_conn, 'is_open') and temp_conn.is_open:
        temp_conn.close()
        print("Closed serial port.")
    
    socketio.emit('connection_status', {'status': 'disconnected'})
    print("Client disconnected.")

if __name__ == '__main__':
    print(f"--- Starting BetaOne Server ---")
    print(f"Python executable: {sys.executable}")
    print("Available serial ports:")
    try:
        ports = serial.tools.list_ports.comports()
        for port in ports:
            print(f"  {port.device}: {port.description}")
    except Exception as e:
        print(f"  Error listing ports: {e}")
    
    socketio.run(app, debug=True, port=5000, use_reloader=False)