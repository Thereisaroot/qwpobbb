const ws = new WebSocket("ws://<host-ip>:8808/ws");
ws.onmessage = ev => console.log("recv:", ev.data.length);

