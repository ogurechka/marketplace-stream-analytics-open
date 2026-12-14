def classify(previous2, previous, current):
    if current >= previous * 3 and current >= 3:
        return "SPIKE"

    if (
        current > previous
        and previous > previous2
        and current >= previous * 1.2
    ):
        return "GROWTH"

    if (
        current < previous
        and previous < previous2
        and current <= previous * 0.8
    ):
        return "DECLINE"

    return "STABLE"


tests = [
    {
        "name": "Stable demand",
        "values": (10, 10, 10),
        "expected": "STABLE"
    },
    {
        "name": "Increasing demand",
        "values": (5, 8, 12),
        "expected": "GROWTH"
    },
    {
        "name": "Decreasing demand",
        "values": (12, 8, 6),
        "expected": "DECLINE"
    },
    {
        "name": "Demand spike",
        "values": (5, 5, 20),
        "expected": "SPIKE"
    },  
    {
        "name": "Growth exactly 20 percent",
        "values": (5, 10, 12),
        "expected": "GROWTH"
    },
    {
        "name": "Growth below 20 percent",
        "values": (5, 10, 11),
        "expected": "STABLE"
    },
    {
        "name": "Spike exactly 3x",
        "values": (5, 5, 15),
        "expected": "SPIKE"
    },
    {
        "name": "Spike below 3x",
        "values": (5, 5, 14),
        "expected": "STABLE"
    }
]

print("===== TREND CLASSIFICATION TESTS =====")

passed = 0

for test in tests:
    actual = classify(*test["values"])
    expected = test["expected"]

    status = "PASS" if actual == expected else "FAIL"

    print(
        f"{test['name']}: "
        f"expected={expected}, actual={actual} [{status}]"
    )

    if actual == expected:
        passed += 1

print("======================================")
print(f"Passed: {passed}/{len(tests)}")
print(f"Failed: {len(tests) - passed}/{len(tests)}")

assert passed == len(tests), "Some trend classification tests failed!"

print("ALL TESTS PASSED")
