import asyncio
import json
import os
import websockets

# Diccionario de salas: { "codigo_sala": set(websockets) }
rooms = {}
# Guarda qué sala tiene cada conexión: { websocket: "codigo_sala" }
client_rooms = {}


async def broadcast(room_code, payload, exclude_ws=None):
  if room_code not in rooms:
    return
  message = json.dumps(payload)
  dead = []
  for ws in rooms[room_code]:
    if ws is exclude_ws:
      continue
    try:
      await ws.send(message)
    except Exception:
      dead.append(ws)
  for ws in dead:
    rooms[room_code].discard(ws)


async def cleanup_client(ws):
  room_code = client_rooms.pop(ws, None)
  if room_code and room_code in rooms:
    rooms[room_code].discard(ws)
    await broadcast(room_code, {"type": "player_left", "room": room_code})
    if not rooms[room_code]:
      del rooms[room_code]


async def handler(ws):
  try:
    async for raw_msg in ws:
      try:
        data = json.loads(raw_msg)
      except json.JSONDecodeError:
        await ws.send(json.dumps({"type": "error", "msg": "JSON inválido"}))
        continue

      msg_type = data.get("type")

      if msg_type == "create_room":
        room_code = str(data.get("room", "")).strip().upper()
        player_name = data.get("player", "Jugador")
        if not room_code:
          await ws.send(
              json.dumps({"type": "error", "msg": "Falta código de sala"})
          )
          continue
        await cleanup_client(ws)
        rooms.setdefault(room_code, set()).add(ws)
        client_rooms[ws] = room_code
        await ws.send(
            json.dumps(
                {"type": "room_created", "room": room_code, "player": player_name}
            )
        )

      elif msg_type == "join_room":
        room_code = str(data.get("room", "")).strip().upper()
        player_name = data.get("player", "Jugador")
        if room_code not in rooms or len(rooms[room_code]) == 0:
          await ws.send(
              json.dumps({"type": "error", "msg": "La sala no existe"})
          )
          continue
        await cleanup_client(ws)
        rooms[room_code].add(ws)
        client_rooms[ws] = room_code
        await ws.send(
            json.dumps(
                {"type": "room_joined", "room": room_code, "player": player_name}
            )
        )
        await broadcast(
            room_code,
            {"type": "player_joined", "room": room_code, "player": player_name},
            exclude_ws=ws,
        )

      elif msg_type == "game_event":
        room_code = client_rooms.get(ws)
        if room_code:
          await broadcast(room_code, data, exclude_ws=ws)

      elif msg_type == "ping":
        await ws.send(json.dumps({"type": "pong"}))

  except websockets.exceptions.ConnectionClosed:
    pass
  finally:
    await cleanup_client(ws)


async def main():
  port = int(os.environ.get("PORT", 10000))
  async with websockets.serve(handler, "0.0.0.0", port):
    print(f"Servidor GUERRA DEKO RPG 1 activo en puerto {port}")
    await asyncio.Future()


if __name__ == "__main__":
  asyncio.run(main())