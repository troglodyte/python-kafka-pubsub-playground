from constants import STUDENT_QUEUE
from QueueController import *

def main() -> None:
    count: int = 0
    with open('dummy_data/students.jsonl', 'r') as students_file:
        for line in students_file:
            student = json.loads(line)
            print(f'Student with the first name: \'{student['first_name']}\' sent to the queue')
            send_message(STUDENT_QUEUE, student)
            count += 1

    print(f'Done! {count} students sent to the queue')
    flush_producer()
    total: int = get_topic_count(STUDENT_QUEUE)
    print(f'Total items in topic: {total}')


if __name__ == "__main__":
    main()
