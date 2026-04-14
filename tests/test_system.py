from robot.jetbot import JetBot
from cloud_service.player import classify_state

def test_jetbot_forward():
    bot = JetBot("test_bot")
    bot.forward(0.8)
    assert bot.left_motor == 0.8
    assert bot.right_motor == 0.8

def test_jetbot_stop():
    bot = JetBot("test_bot")
    bot.forward(1.0)
    bot.stop()
    assert bot.left_motor == 0.0
    assert bot.right_motor == 0.0

def test_jetbot_execute():
    bot = JetBot("test_bot")
    assert bot.execute("left", speed=0.5) is True
    assert bot.left_motor == -0.5
    assert bot.right_motor == 0.5

def test_jetbot_unknown_command():
    bot = JetBot("test_bot")
    assert bot.execute("fly") is False

def test_jetbot_sensors():
    bot = JetBot("test_bot")
    sensors = bot.read_sensors()
    assert "state" in sensors
    assert "heading" in sensors
    assert "timestamp" in sensors
    assert isinstance(sensors["state"], float)

def test_classify_state():
    assert classify_state(25.0) == "normal"
    assert classify_state(26.5) == "warning"
    assert classify_state(28.5) == "critical"
