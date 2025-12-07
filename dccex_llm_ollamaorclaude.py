import socket
import json
import requests
import time
import threading
from datetime import datetime
from collections import deque
import os

class DCCEXController:
    """DCC-EX Command Station Controller with improved timeout handling"""
    
    def __init__(self, ip_address, port=2560):
        self.ip_address = ip_address
        self.port = port
        self.socket = None
        self.max_retries = 3
        self.retry_delay = 1  # seconds
        self.command_delay = 0.1  # Delay between commands to prevent overwhelming CS
        self.last_command_time = 0
        self.command_lock = threading.Lock()
        
        # Command queue for rate limiting
        self.command_queue = deque()
        self.queue_thread = None
        self.queue_running = False
    
    def connect(self):
        """Connect to DCC-EX with retry logic"""
        for attempt in range(self.max_retries):
            try:
                if self.socket:
                    try:
                        self.socket.close()
                    except:
                        pass
                    self.socket = None
                
                self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.socket.settimeout(10)  # Connection timeout
                
                # Enable TCP keepalive
                self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                
                self.socket.connect((self.ip_address, self.port))
                print(f"✓ Connected to DCC-EX at {self.ip_address}")
                
                # Start command queue processor
                self._start_queue_processor()
                
                # Clear any initial data
                time.sleep(0.5)
                try:
                    self.socket.setblocking(0)
                    try:
                        self.socket.recv(1024)
                    except:
                        pass
                    self.socket.setblocking(1)
                except:
                    pass
                
                return True
                
            except Exception as e:
                print(f"✗ Connection attempt {attempt + 1}/{self.max_retries} failed: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)
                else:
                    print(f"✗ All connection attempts failed")
                    return False
        
        return False
    
    def disconnect(self):
        """Safely disconnect from DCC-EX"""
        self._stop_queue_processor()
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
            finally:
                self.socket = None
    
    def is_connected(self):
        """Check if socket is still connected"""
        if not self.socket:
            return False
        try:
            # Try to peek at the socket without removing data
            self.socket.setblocking(0)
            try:
                data = self.socket.recv(1, socket.MSG_PEEK)
                if len(data) == 0:
                    return False
            except BlockingIOError:
                # No data available, but socket is alive
                return True
            except:
                return False
            finally:
                self.socket.setblocking(1)
            return True
        except:
            return False
    
    def _start_queue_processor(self):
        """Start background thread to process command queue"""
        if not self.queue_running:
            self.queue_running = True
            self.queue_thread = threading.Thread(target=self._process_queue, daemon=True)
            self.queue_thread.start()
    
    def _stop_queue_processor(self):
        """Stop background queue processor"""
        self.queue_running = False
        if self.queue_thread:
            self.queue_thread.join(timeout=2)
    
    def _process_queue(self):
        """Background thread that processes queued commands with rate limiting"""
        while self.queue_running:
            if self.command_queue:
                command_data = self.command_queue.popleft()
                command = command_data['command']
                callback = command_data.get('callback')
                
                # Execute with rate limiting
                result = self._send_command_immediate(command)
                
                if callback:
                    callback(result)
                
                # Rate limiting delay
                time.sleep(self.command_delay)
            else:
                time.sleep(0.05)  # Short sleep when queue is empty
    
    def send_command(self, command, auto_reconnect=True, use_queue=False):
        """
        Send command with automatic reconnection on failure
        
        Args:
            command: DCC-EX command to send (without angle brackets)
            auto_reconnect: Whether to attempt reconnection on failure
            use_queue: Whether to queue command (for non-critical commands)
        """
        if use_queue:
            # Add to queue for background processing
            self.command_queue.append({'command': command})
            return {"success": True, "queued": True}
        else:
            # Send immediately with retry logic
            max_attempts = 2 if auto_reconnect else 1
            
            for attempt in range(max_attempts):
                # Check connection before sending
                if not self.socket or not self.is_connected():
                    print(f"⚠️ Connection lost. Attempting to reconnect...")
                    if not self.connect():
                        return {"success": False, "error": "Failed to reconnect to DCC-EX"}
                
                result = self._send_command_immediate(command)
                
                if result["success"]:
                    return result
                
                # Handle connection errors with retry
                if "Connection" in result.get("error", ""):
                    self.disconnect()
                    if attempt < max_attempts - 1 and auto_reconnect:
                        print(f"🔄 Retrying command after reconnection...")
                        time.sleep(self.retry_delay)
                        continue
                
                return result
            
            return {"success": False, "error": "Max retry attempts exceeded"}
    
    def _send_command_immediate(self, command):
        """
        Internal method to send command immediately without queuing
        Uses lock to prevent concurrent sends
        """
        with self.command_lock:
            try:
                # Rate limiting - ensure minimum time between commands
                elapsed = time.time() - self.last_command_time
                if elapsed < self.command_delay:
                    time.sleep(self.command_delay - elapsed)
                
                formatted_command = f"<{command}>\n"
                self.socket.sendall(formatted_command.encode('utf-8'))
                
                # Increase timeout for busy command station
                self.socket.settimeout(8)  # Increased from 5 to 8 seconds
                
                # Read response with retry logic
                response = ""
                start_time = time.time()
                
                while time.time() - start_time < 8:
                    try:
                        chunk = self.socket.recv(1024).decode('utf-8')
                        if chunk:
                            response += chunk
                            # Check if we got a complete response
                            if '>' in response or '\n' in response:
                                break
                    except socket.timeout:
                        if response:  # Got partial response
                            break
                        raise
                
                self.last_command_time = time.time()
                
                return {"success": True, "response": response.strip()}
                
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as e:
                return {"success": False, "error": f"Connection lost: {e}"}
            
            except socket.timeout:
                # Don't print warning for status/heartbeat commands
                if command not in ['s', 'c']:
                    print(f"⚠️ Command timeout: <{command}> - DCC-EX may be busy")
                return {"success": False, "error": "Command timeout"}
            
            except Exception as e:
                print(f"⚠️ Unexpected error: {e}")
                return {"success": False, "error": str(e)}


class OllamaDCCEXTool:
    """
    AI assistant with DCC-EX control tools.
    Supports both Ollama (local) and Claude API (cloud).
    """
    
    def __init__(self, dccex_ip="192.168.1.123", api_choice="claude", 
                 ollama_url="http://localhost:11434", claude_api_key=None,
                 default_loco=None, layout_name=None, loco_description=None):
        self.dcc = DCCEXController(dccex_ip)
        
        # API configuration
        self.api_choice = api_choice.lower()
        self.ollama_url = ollama_url
        self.ollama_model = "llama3.1:8b"
        
        # Claude API setup
        self.claude_api_key = claude_api_key
        self.claude_client = None
        if self.api_choice == "claude" and claude_api_key:
            try:
                from anthropic import Anthropic
                self.claude_client = Anthropic(api_key=claude_api_key)
                print("✓ Claude API client initialized")
            except ImportError:
                print("⚠️ Anthropic library not found. Install with: pip install anthropic --break-system-packages")
                print("Falling back to Ollama...")
                self.api_choice = "ollama"
        
        # Global variables
        self.default_loco = default_loco
        self.layout_name = layout_name
        self.loco_description = loco_description
        
        # Scheduled command queue
        self.scheduled_commands = []
        self.scheduler_thread = None
        self.scheduler_running = False
        
        # Define tools (same format for both Ollama and Claude)
        self.tools = [
            # READ-ONLY / QUERY TOOLS
            {
                "type": "function",
                "function": {
                    "name": "check_power_status",
                    "description": "Check if track power is currently ON or OFF (read-only, does not change anything)",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "get_current_reading",
                    "description": "Get the current draw reading from the track in milliamps (read-only)",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "get_system_status",
                    "description": "Get general DCC-EX command station status and information (read-only)",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "answer_question",
                    "description": "Use this when the user is asking a general question about trains, DCC, or the layout that doesn't require sending commands. Provides information without changing anything.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "question_type": {
                                "type": "string",
                                "description": "Type of question: 'general_knowledge', 'how_to', 'troubleshooting', 'layout_info', 'function_status'"
                            }
                        },
                        "required": ["question_type"]
                    }
                }
            },
            # CONTROL TOOLS
            {
                "type": "function",
                "function": {
                    "name": "power_on",
                    "description": "Turn the track power ON to enable locomotive operation",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "power_off",
                    "description": "Turn the track power OFF to disable locomotive operation",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "set_throttle",
                    "description": "Control a locomotive's speed and direction",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "cab_address": {
                                "type": "integer",
                                "description": "DCC address of the locomotive (1-9999)"
                            },
                            "speed": {
                                "type": "integer",
                                "description": "Speed value from 0 to 126 (0 = stop, 1 = emergency stop)"
                            },
                            "direction": {
                                "type": "integer",
                                "description": "Direction: 1 for forward, 0 for reverse",
                                "enum": [0, 1]
                            }
                        },
                        "required": ["cab_address", "speed", "direction"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "set_function",
                    "description": "Control locomotive functions like lights (F0), bell (F1), horn (F2), short whistle (F3), mute (F8), etc. F8 uses latching behavior: state=1 mutes sound, state=0 unmutes sound.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "cab_address": {
                                "type": "integer",
                                "description": "DCC address of the locomotive"
                            },
                            "function": {
                                "type": "integer",
                                "description": "Function number: 0=headlight, 1=bell, 2=horn, 8=mute"
                            },
                            "state": {
                                "type": "integer",
                                "description": "Function state: 1 for ON, 0 for OFF. For F8: 1=muted, 0=unmuted",
                                "enum": [0, 1]
                            }
                        },
                        "required": ["cab_address", "function", "state"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "emergency_stop",
                    "description": "Emergency stop all locomotives immediately",
                    "parameters": {
                        "type": "object",
                        "properties": {},
                        "required": []
                    }
                }
            },
            # ACCESSORY CONTROL TOOLS
            {
                "type": "function",
                "function": {
                    "name": "throw_accessory",
                    "description": "Activate/throw a DCC accessory decoder (turnout, signal, light, etc.). For LGB decoders with CV1=1, addresses 1-4 control outputs A-D. State 1=activate/throw, 0=deactivate/close.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "address": {
                                "type": "integer",
                                "description": "DCC accessory address (1-2044). For LGB 55525 decoder with CV1=1, use addresses 1-4 for outputs A-D."
                            },
                            "state": {
                                "type": "integer",
                                "description": "Accessory state: 1 to activate/throw, 0 to deactivate/close",
                                "enum": [0, 1]
                            }
                        },
                        "required": ["address", "state"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "activate_accessory_timed",
                    "description": "Activate a DCC accessory for a specific duration (automatically turns it on, then off after delay). Perfect for momentary effects like lights, sounds, or animations.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "address": {
                                "type": "integer",
                                "description": "DCC accessory address (1-2044)"
                            },
                            "duration_seconds": {
                                "type": "integer",
                                "description": "How long to keep the accessory activated (1-30 seconds recommended)"
                            }
                        },
                        "required": ["address", "duration_seconds"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "schedule_command",
                    "description": "Schedule a command to execute after a delay (runs in background, doesn't block)",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "command_type": {
                                "type": "string",
                                "description": "Type of command: 'throttle', 'function', or 'accessory'",
                                "enum": ["throttle", "function", "accessory"]
                            },
                            "delay_seconds": {
                                "type": "integer",
                                "description": "Seconds to wait before executing"
                            },
                            "cab_address": {
                                "type": "integer",
                                "description": "DCC address of the locomotive (for throttle/function commands)"
                            },
                            "accessory_address": {
                                "type": "integer",
                                "description": "DCC accessory address (for accessory commands)"
                            },
                            "speed": {
                                "type": "integer",
                                "description": "Speed (REQUIRED for throttle commands, 0-126)"
                            },
                            "direction": {
                                "type": "integer",
                                "description": "Direction (REQUIRED for throttle commands: 0=reverse, 1=forward)"
                            },
                            "function": {
                                "type": "integer",
                                "description": "Function number (REQUIRED for function commands, e.g., 0=headlight, 1=bell, 2=horn)"
                            },
                            "state": {
                                "type": "integer",
                                "description": "State (REQUIRED for function/accessory commands: 0=OFF, 1=ON)",
                                "enum": [0, 1]
                            }
                        },
                        "required": ["command_type", "delay_seconds"]
                    }
                }
            }
        ]
        
        # Build system prompt
        system_prompt = self._build_system_prompt()
        
        # Initialize conversation history
        self.conversation_history = [
            {
                "role": "system" if self.api_choice == "ollama" else "user",
                "content": system_prompt if self.api_choice == "ollama" else f"[SYSTEM CONTEXT]\n{system_prompt}\n\nPlease acknowledge you understand this context."
            }
        ]
        
        # For Claude, add initial acknowledgment
        if self.api_choice == "claude":
            self.conversation_history.append({
                "role": "assistant",
                "content": "I understand. I'm ready to help you control your DCC-EX model railroad system."
            })
    
    def _build_system_prompt(self):
        """Build system prompt with context"""
        prompt = """You are a friendly model railroad AI assistant controlling a DCC-EX command station.

IMPORTANT: You have two types of tools available:
1. READ-ONLY tools (check_power_status, get_current_reading, get_system_status, answer_question) - these ONLY retrieve information
2. CONTROL tools (power_on, power_off, set_throttle, set_function, throw_accessory, etc.) - these CHANGE things

When the user asks a QUESTION (e.g., "what is...", "how does...", "is the power on?", "what's the current?"), use READ-ONLY tools.
When the user gives a COMMAND (e.g., "turn on power", "start the train", "blow the horn", "throw turnout 4"), use CONTROL tools.

Be helpful and confirm actions clearly when controlling equipment.
Be informative when answering questions.
"""
        
        prompt += """
CRITICAL - F8 Mute Function (LATCHING BEHAVIOR):
F8 controls mute with standard ON/OFF states:
- F8=1 (ON) = Sound MUTED (no sound)
- F8=0 (OFF) = Sound UNMUTED (sound playing)

When user says "mute" or "mute the sound":
- Call set_function with function=8, state=1 (turns mute ON)

When user says "unmute" or "turn sound on":
- Call set_function with function=8, state=0 (turns mute OFF)

This is a normal latching function like the headlight - it stays in the state you set it to.

"""
        
        prompt += """
CRITICAL - DCC Accessory Control:
DCC accessories include turnouts/switches, signals, lights, animated features, and sound modules.

For LGB 55525 decoder with CV1=1:
- Address 1 = Output A (Terminal A)
- Address 2 = Output B (Terminal B)
- Address 3 = Output C (Terminal C)
- Address 4 = Output D (Terminal D)

States:
- State 1 = Activate/Throw/ON
- State 0 = Deactivate/Close/OFF

Example commands:
- "throw turnout 4" → throw_accessory(address=4, state=1)
- "close turnout 4" → throw_accessory(address=4, state=0)
- "turn on light at address 3" → throw_accessory(address=3, state=1)
- "blink light 4 for 2 seconds" → activate_accessory_timed(address=4, duration_seconds=2)

For sequences with accessories:
- Use activate_accessory_timed for temporary activations
- Use schedule_command for complex sequences
"""
        
        prompt += """
CRITICAL - Timed Function Activations:
When a function (horn, bell, etc.) should be active for X seconds:
1. Turn the function ON immediately (or at scheduled time): set_function with state=1
2. ALWAYS schedule turning it OFF after X seconds: schedule_command with state=0

Example: "horn for 3 seconds"
- set_function: cab_address=X, function=2, state=1 (turn on now)
- schedule_command: cab_address=X, function=2, state=0, delay_seconds=3 (turn off after 3 sec)

CRITICAL - Sequential Timed Events:
For sequences like "horn for 2 seconds, wait 1 second, then bell for 3 seconds":
Calculate CUMULATIVE delays from the start time. DO NOT use blocking delays.

Example breakdown:
- Time 0s: Turn horn ON (set_function immediately)
- Time 2s: Turn horn OFF (schedule_command, delay=2)
- Time 3s: Turn bell ON (schedule_command, delay=3)
- Time 6s: Turn bell OFF (schedule_command, delay=6)

Each delay_seconds is the TOTAL time from NOW, not from the previous event.

"""
        
        prompt += """
Speed Changes - IMPORTANT RULES:
1. If user gives an EXACT NUMBER (e.g., 'set speed to 20', 'speed 20'), use EXACTLY that number - DO NOT modify it
2. If user says 'faster' or 'slower' WITHOUT a number, increase/decrease current speed by 10%
3. If user gives a PERCENTAGE (e.g., '50% faster'), calculate from current speed
4. NEVER apply percentage changes to explicit numeric values

"""
        
        if self.layout_name:
            prompt += f"Layout: {self.layout_name}\n"
        
        if self.default_loco:
            prompt += f"Default locomotive: Address {self.default_loco}. The address should be used in the cab variable when sending commands. This cab variable can only change when the user updates it via a command."
            if self.loco_description:
                prompt += f" ({self.loco_description})"
            prompt += "\n"
            prompt += f"When the user says 'my train', 'the train', 'engine', 'cab', or 'the locomotive' without specifying an address, use locomotive {self.default_loco}.\n"
        
        prompt += """
Common DCC functions:
- F0: Headlight
- F1: Bell
- F2: Horn/Whistle (long horn)
- F3: Short Whistle
- F8: Mute (1=muted, 0=unmuted - latching function)

Common accessory terminology:
- "Turnout", "switch", "point" = track switch device
- "Throw" or "diverge" = switch to curved route (state 1)
- "Close" or "straight" = switch to straight route (state 0)
- "Signal" = railroad signal light
- "Accessory" = any DCC decoder that's not a locomotive

Execute commands in the order requested. Be concise but friendly."""
        
        return prompt
    
    def connect(self):
        """Connect to DCC-EX"""
        connected = self.dcc.connect()
        if connected:
            self._start_scheduler()
            self._start_heartbeat()
        
        return connected
    
    def disconnect(self):
        """Disconnect from DCC-EX"""
        self._stop_scheduler()
        self.dcc.disconnect()
    
    def _start_scheduler(self):
        """Start background scheduler thread"""
        if not self.scheduler_running:
            self.scheduler_running = True
            self.scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
            self.scheduler_thread.start()
    
    def _stop_scheduler(self):
        """Stop background scheduler thread"""
        self.scheduler_running = False
        if self.scheduler_thread:
            self.scheduler_thread.join(timeout=2)
    
    def _scheduler_loop(self):
        """Background thread that executes scheduled commands"""
        while self.scheduler_running:
            current_time = time.time()
            
            # Check for commands ready to execute
            commands_to_execute = [cmd for cmd in self.scheduled_commands if cmd['execute_at'] <= current_time]
            
            for cmd in commands_to_execute:
                print(f"⏰ Executing scheduled command: {cmd['description']}")
                
                if cmd['type'] == 'function':
                    self.dcc.send_command(f"F {cmd['cab']} {cmd['function']} {cmd['state']}")
                elif cmd['type'] == 'throttle':
                    self.dcc.send_command(f"t {cmd['cab']} {cmd['speed']} {cmd['direction']}")
                elif cmd['type'] == 'accessory':
                    self.dcc.send_command(f"a {cmd['address']} {cmd['state']}")
                
                self.scheduled_commands.remove(cmd)
            
            time.sleep(0.1)  # Check every 100ms
    
    def _start_heartbeat(self):
        """Start heartbeat thread to keep connection alive"""
        def heartbeat_loop():
            while self.scheduler_running:
                if self.dcc.is_connected():
                    # Send status check to keep connection alive (use queue to not block)
                    self.dcc.send_command("s", auto_reconnect=True, use_queue=True)
                time.sleep(30)  # Check every 30 seconds
        
        heartbeat_thread = threading.Thread(target=heartbeat_loop, daemon=True)
        heartbeat_thread.start()
    
    def execute_tool(self, tool_name, arguments):
        """Execute a tool call"""
        print(f"🔧 Executing: {tool_name} with {arguments}")
        
        # READ-ONLY TOOLS
        if tool_name == "check_power_status":
            result = self.dcc.send_command("s")
            return json.dumps({
                "action": "check_power_status",
                "result": result,
                "info": "Queried track power status (read-only)"
            })
        
        elif tool_name == "get_current_reading":
            result = self.dcc.send_command("c")
            return json.dumps({
                "action": "get_current_reading",
                "result": result,
                "info": "Retrieved current draw from track (read-only)"
            })
        
        elif tool_name == "get_system_status":
            result = self.dcc.send_command("s")
            return json.dumps({
                "action": "get_system_status",
                "result": result,
                "info": "Retrieved system status (read-only)"
            })
        
        elif tool_name == "answer_question":
            question_type = arguments.get("question_type", "general")
            return json.dumps({
                "action": "answer_question",
                "question_type": question_type,
                "info": "This is an informational query - no commands were sent to the layout"
            })
        
        # CONTROL TOOLS
        elif tool_name == "power_on":
            result = self.dcc.send_command("1")
            return json.dumps({"action": "power_on", "result": result})
        
        elif tool_name == "power_off":
            result = self.dcc.send_command("0")
            return json.dumps({"action": "power_off", "result": result})
        
        elif tool_name == "set_throttle":
            cab = int(arguments.get("cab_address"))
            speed = int(arguments.get("speed"))
            direction = int(arguments.get("direction"))
            result = self.dcc.send_command(f"t {cab} {speed} {direction}")
            return json.dumps({
                "action": "set_throttle",
                "cab": cab,
                "speed": speed,
                "direction": "forward" if direction == 1 else "reverse",
                "result": result
            })
        
        elif tool_name == "set_function":
            cab = int(arguments.get("cab_address"))
            function = int(arguments.get("function"))
            state = int(arguments.get("state"))
            
            # Normal function handling - F8 uses latching behavior (1=mute, 0=unmute)
            result = self.dcc.send_command(f"F {cab} {function} {state}")
            
            func_names = {0: "headlight", 1: "bell", 2: "horn", 3: "short whistle", 8: "mute"}
            func_name = func_names.get(function, f"F{function}")
            
            return json.dumps({
                "action": "set_function",
                "cab": cab,
                "function": func_name,
                "state": "ON" if state == 1 else "OFF",
                "result": result
            })
        
        elif tool_name == "emergency_stop":
            result = self.dcc.send_command("!")
            return json.dumps({"action": "emergency_stop", "result": result})
        
        # ACCESSORY CONTROL TOOLS
        elif tool_name == "throw_accessory":
            address = int(arguments.get("address"))
            state = int(arguments.get("state"))
            
            # DCC-EX accessory command: <a ADDRESS SUBADDRESS STATE>
            # For linear addressing, subaddress is typically 0
            result = self.dcc.send_command(f"a {address} {state}")
            
            return json.dumps({
                "action": "throw_accessory",
                "address": address,
                "state": "activated/thrown" if state == 1 else "deactivated/closed",
                "result": result
            })
        
        elif tool_name == "activate_accessory_timed":
            address = int(arguments.get("address"))
            duration = int(arguments.get("duration_seconds"))
            
            # Activate immediately
            result = self.dcc.send_command(f"a {address} 1")
            
            # Schedule deactivation
            execute_at = time.time() + duration
            
            scheduled_cmd = {
                'execute_at': execute_at,
                'type': 'accessory',
                'address': address,
                'state': 0,
                'description': f"Deactivate accessory {address}"
            }
            
            self.scheduled_commands.append(scheduled_cmd)
            
            print(f"📅 Scheduled: Turn off accessory {address} in {duration} seconds")
            
            return json.dumps({
                "action": "activate_accessory_timed",
                "address": address,
                "duration_seconds": duration,
                "immediate_result": result,
                "scheduled_deactivation": datetime.fromtimestamp(execute_at).strftime("%H:%M:%S")
            })
        
        elif tool_name == "schedule_command":
            cmd_type = arguments.get("command_type")
            delay = int(arguments.get("delay_seconds", 0))
            
            execute_at = time.time() + delay
            
            scheduled_cmd = {
                'execute_at': execute_at,
                'type': cmd_type,
                'description': f"{cmd_type} command"
            }
            
            if cmd_type == "function":
                cab = int(arguments.get("cab_address", 0))
                function_num = int(arguments.get("function", 0))
                state = int(arguments.get("state", 1))
                
                scheduled_cmd['cab'] = cab
                scheduled_cmd['function'] = function_num
                scheduled_cmd['state'] = state
                scheduled_cmd['description'] = f"F{function_num} {'ON' if state == 1 else 'OFF'} on cab {cab}"
                
            elif cmd_type == "throttle":
                cab = int(arguments.get("cab_address", 0))
                speed = int(arguments.get("speed", 0))
                direction = int(arguments.get("direction", 1))
                
                scheduled_cmd['cab'] = cab
                scheduled_cmd['speed'] = speed
                scheduled_cmd['direction'] = direction
                scheduled_cmd['description'] = f"Speed {speed} on cab {cab}"
            
            elif cmd_type == "accessory":
                address = int(arguments.get("accessory_address", 0))
                state = int(arguments.get("state", 1))
                
                scheduled_cmd['address'] = address
                scheduled_cmd['state'] = state
                scheduled_cmd['description'] = f"Accessory {address} {'ON' if state == 1 else 'OFF'}"
            
            self.scheduled_commands.append(scheduled_cmd)
            
            print(f"📅 Scheduled: {scheduled_cmd['description']} in {delay} seconds")
            
            return json.dumps({
                "action": "schedule_command",
                "scheduled_at": datetime.fromtimestamp(execute_at).strftime("%H:%M:%S"),
                "delay_seconds": delay,
                "description": scheduled_cmd['description']
            })
        
        else:
            return json.dumps({"error": f"Unknown tool: {tool_name}"})
    
    def chat(self, user_message):
        """
        Send a message to AI and handle tool calls.
        Works with both Ollama and Claude API.
        """
        if self.api_choice == "claude":
            return self._chat_claude(user_message)
        else:
            return self._chat_ollama(user_message)
    
    def _chat_ollama(self, user_message):
        """Chat using local Ollama"""
        self.conversation_history.append({
            "role": "user",
            "content": user_message
        })
        
        max_iterations = 10
        iteration = 0
        
        try:
            while iteration < max_iterations:
                iteration += 1
                
                response = requests.post(
                    f"{self.ollama_url}/api/chat",
                    json={
                        "model": self.ollama_model,
                        "messages": self.conversation_history,
                        "tools": self.tools,
                        "stream": False
                    }
                )
                
                if response.status_code != 200:
                    return f"Error: Ollama API returned {response.status_code}"
                
                assistant_message = response.json()["message"]
                
                if "tool_calls" in assistant_message:
                    self.conversation_history.append(assistant_message)
                    
                    for tool_call in assistant_message["tool_calls"]:
                        function_name = tool_call["function"]["name"]
                        function_args = tool_call["function"]["arguments"]
                        
                        tool_result = self.execute_tool(function_name, function_args)
                        
                        self.conversation_history.append({
                            "role": "tool",
                            "content": tool_result
                        })
                        
                        # Delay between tool calls
                        time.sleep(0.15)
                    
                    continue
                
                else:
                    self.conversation_history.append(assistant_message)
                    return assistant_message["content"]
            
            return "Maximum iterations reached. Commands may not have completed."
        
        except Exception as e:
            return f"Error communicating with Ollama: {e}"
    
    def _chat_claude(self, user_message):
        """Chat using Claude API"""
        if not self.claude_client:
            return "Error: Claude API client not initialized"
        
        # Add user message
        self.conversation_history.append({
            "role": "user",
            "content": user_message
        })
        
        max_iterations = 10
        iteration = 0
        
        try:
            # Convert tools to Claude format
            claude_tools = []
            for tool in self.tools:
                claude_tools.append({
                    "name": tool["function"]["name"],
                    "description": tool["function"]["description"],
                    "input_schema": tool["function"]["parameters"]
                })
            
            while iteration < max_iterations:
                iteration += 1
                
                # Prepare messages (exclude system message for Claude)
                messages = [msg for msg in self.conversation_history if msg["role"] != "system"]
                
                response = self.claude_client.messages.create(
                    model="claude-sonnet-4-20250514",
                    max_tokens=4096,
                    tools=claude_tools,
                    messages=messages
                )
                
                # Check if Claude wants to use tools
                if response.stop_reason == "tool_use":
                    # Add assistant's response to history
                    self.conversation_history.append({
                        "role": "assistant",
                        "content": response.content
                    })
                    
                    # Process each tool use
                    tool_results = []
                    for block in response.content:
                        if block.type == "tool_use":
                            tool_result = self.execute_tool(block.name, block.input)
                            tool_results.append({
                                "type": "tool_result",
                                "tool_use_id": block.id,
                                "content": tool_result
                            })
                            time.sleep(0.15)
                    
                    # Add tool results to conversation
                    self.conversation_history.append({
                        "role": "user",
                        "content": tool_results
                    })
                    
                    continue
                
                else:
                    # Extract text response
                    text_response = ""
                    for block in response.content:
                        if hasattr(block, "text"):
                            text_response += block.text
                    
                    self.conversation_history.append({
                        "role": "assistant",
                        "content": text_response
                    })
                    
                    return text_response
            
            return "Maximum iterations reached. Commands may not have completed."
        
        except Exception as e:
            return f"Error communicating with Claude API: {e}"


def load_claude_token(token_file="claude_token.txt"):
    """Load Claude API token from file"""
    if os.path.exists(token_file):
        try:
            with open(token_file, 'r') as f:
                token = f.read().strip()
                if token:
                    return token
        except Exception as e:
            print(f"⚠️ Error reading token file: {e}")
    return None


def save_claude_token(token, token_file="claude_token.txt"):
    """Save Claude API token to file"""
    try:
        with open(token_file, 'w') as f:
            f.write(token.strip())
        print(f"✓ Token saved to {token_file}")
        return True
    except Exception as e:
        print(f"⚠️ Error saving token: {e}")
        return False


# Example usage
if __name__ == "__main__":
    print("=" * 60)
    print("🚂 AI DCC-EX Assistant with F8 Mute Toggle Fix")
    print("=" * 60)
    print()
    
    # API Selection
    print("Choose AI backend:")
    print("  1. Ollama (local, free)")
    print("  2. Claude API (cloud, requires API key)")
    print()
    
    api_choice_input = input("Enter choice [1]: ").strip()
    if not api_choice_input:
        api_choice_input = "1"
    
    api_choice = "ollama" if api_choice_input == "1" else "claude"
    claude_api_key = None
    
    # Handle Claude API key
    if api_choice == "claude":
        print()
        print("Claude API Key Setup:")
        
        # Try to load existing token
        existing_token = load_claude_token()
        if existing_token:
            print(f"✓ Found existing token: {existing_token[:15]}...")
            use_existing = input("Use this token? [Y/n]: ").strip().lower()
            if use_existing != 'n':
                claude_api_key = existing_token
        
        # Get new token if needed
        if not claude_api_key:
            print("\nGet your API key from: https://console.anthropic.com/")
            token_input = input("Enter your Claude API key: ").strip()
            
            if token_input:
                claude_api_key = token_input
                save_choice = input("Save token for future use? [Y/n]: ").strip().lower()
                if save_choice != 'n':
                    save_claude_token(claude_api_key)
            else:
                print("⚠️ No API key provided. Falling back to Ollama...")
                api_choice = "ollama"
    
    print()
    print("=" * 60)
    
    # DCC-EX Configuration
    dccex_ip = input("Enter DCC-EX IP address [192.168.1.74]: ").strip()
    if not dccex_ip:
        dccex_ip = "192.168.1.74"
    
    default_loco_input = input("Enter default locomotive address (or press Enter to skip): ").strip()
    default_loco = None
    if default_loco_input:
        try:
            default_loco = int(default_loco_input)
        except ValueError:
            print("Invalid number, skipping default locomotive")
    
    layout_name = input("Enter your layout name (or press Enter to skip): ").strip()
    if not layout_name:
        layout_name = None
    
    loco_description = None
    if default_loco:
        loco_desc_input = input(f"Describe locomotive {default_loco} (e.g. 'Big Boy steam', 'Amtrak diesel') [optional]: ").strip()
        if loco_desc_input:
            loco_description = loco_desc_input
    
    print()
    print("=" * 60)
    print("Configuration Summary:")
    print(f"  AI Backend: {api_choice.upper()}")
    print(f"  DCC-EX IP: {dccex_ip}")
    print(f"  Default Locomotive: {default_loco if default_loco else 'None'}")
    if loco_description:
        print(f"  Description: {loco_description}")
    print(f"  Layout Name: {layout_name if layout_name else 'None'}")
    print("=" * 60)
    print()
    
    # Create assistant
    assistant = OllamaDCCEXTool(
        dccex_ip=dccex_ip,
        api_choice=api_choice,
        claude_api_key=claude_api_key,
        default_loco=default_loco,
        layout_name=layout_name,
        loco_description=loco_description
    )
    
    # Connect to DCC-EX
    if not assistant.connect():
        print("Failed to connect to DCC-EX. Exiting.")
        exit(1)
    
    print("=" * 60)
    print("✅ Connected! Type your commands:")
    print()
    print("Locomotive Examples:")
    print("  • 'Turn on the power'")
    print("  • 'Set speed to 50'")
    print("  • 'Mute the engine' (toggles sound on/off)")
    print("  • 'Ring the bell for 3 seconds'")
    print("  • 'Horn for 2 seconds, wait 1 second, horn again'")
    print("  • 'Stop the train'")
    print()
    print("Accessory Examples (for LGB 55525 decoder):")
    print("  • 'Throw turnout 4' (activate address 4)")
    print("  • 'Close turnout 3' (deactivate address 3)")
    print("  • 'Turn on light at address 2'")
    print("  • 'Blink light 4 for 5 seconds'")
    print("  • 'Flash address 1 for 2 seconds'")
    print()
    print("Type 'quit' to exit")
    print("=" * 60)
    print()
    
    # Chat loop
    try:
        while True:
            user_input = input("You: ").strip()
            
            if user_input.lower() in ['quit', 'exit', 'bye']:
                break
            
            if not user_input:
                continue
            
            print()
            response = assistant.chat(user_input)
            print(f"Assistant: {response}")
            print()
    
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
    
    finally:
        assistant.disconnect()
        print("\n✓ Disconnected from DCC-EX")