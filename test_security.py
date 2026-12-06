from security import make_message, verify_message

good = make_message("temp1", "temperature", 1, "21.5")
print("1 valid:        ", verify_message(good))
print("2 replay:       ", verify_message(good))              # same message again

tampered = good.replace(b"21.5", b"99.9")
print("3 tampered:     ", verify_message(tampered))

wrong_label = make_message("temp1", "humidity", 2, "40")
print("4 wrong label:  ", verify_message(wrong_label))

print("5 unknown sensor:", verify_message(b"evil|temperature|1|50|abc"))