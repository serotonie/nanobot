from nanobot.bus.events import INBOUND_META_TURN_ID

WEBUI_TURN_METADATA_KEY = INBOUND_META_TURN_ID
WEBUI_SYSTEM_COMMAND_TURN_PREFIX = "webui-system:"
WEBUI_PRESET_DRAFT_KEY = "_webui_preset_draft"
# Set by authenticated WebUI ingress, never copied from an envelope's metadata.
WEBUI_RESTART_CONTROL_METADATA_KEY = "_webui_restart_control"
WEBSOCKET_TURN_OWNER_METADATA_KEY = "_websocket_turn_owner"
WEBUI_MESSAGE_SOURCE_METADATA_KEY = "_webui_message_source"
<<<<<<< HEAD
WEBUI_PREPERSISTED_DELIVERY_KEY = "_webui_prepersisted_delivery"
=======
# Only authenticated, saved WebUI chat inputs can offer session tools to their agent.
WEBUI_SESSION_TOOLS_METADATA_KEY = "_webui_session_tools"
>>>>>>> 55265dcede0f97d79f2c68ad61aaa6164d4fe9b3
