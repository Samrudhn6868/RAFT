="5001"; ="replica1"; ="replica2=http://localhost:5002,replica3=http://localhost:5003"
Start-Process node ".\replica\server.js"

="5002"; ="replica2"; ="replica1=http://localhost:5001,replica3=http://localhost:5003"
Start-Process node ".\replica\server.js"

="5003"; ="replica3"; ="replica1=http://localhost:5001,replica2=http://localhost:5002"
Start-Process node ".\replica\server.js"

="4000"; ="replica1=http://localhost:5001,replica2=http://localhost:5002,replica3=http://localhost:5003"
Start-Process node ".\gateway\server.js"

Start-Process python "-m http.server 3000" -WorkingDirectory ".\frontend"
