import inspect

# Look in the main function and run the code first - it should be enough to solve the task

class Database:
    def __init__(self):
        # stores (timestamp, value) for each key
        self.records = {'x': (-1, 0), 'y': (-1, 0), 'z': (-1, 0)}

    def update_with(self, updates, timestamp):
        for key, value in updates.items():
            if key not in self.records:
                self.records[key] = (timestamp, value)
            elif self.records[key][0] < timestamp:
                self.records[key] = (timestamp, value)

    def get_snapshot(self):
        # returns set of (key, value) tuples
        return {(k, v) for k, (_, v) in self.records.items()}


class Transaction:
    def __init__(self, tx_id, operations):
        self.tx_id = tx_id
        self.operations = operations

    def print_operations(self):
        def print_op(op, indent=0):
            if op[0] == 'if':
                print(indent * '   ', 'if', op[1], op[2], op[3])
                for inner_op in op[4]:
                    print_op(inner_op, indent + 1)
            elif op[0] == 'read':
                if len(op) == 3:
                    print(indent * '   ', op[0], f'({op[1]}) save to {op[2]}')
                else:
                    print(indent * '   ', op[0], f'({op[1]})')
            elif op[0] == 'write':
                if len(op) == 4:
                    print(indent * '   ', op[0], f'({op[1]}) <- {op[2]} {inspect.getsource(op[3])[:-1]}')
                else:
                    print(indent * '   ', op[0], f'({op[1]}) <- {op[2]}')

        for op in self.operations:
            print_op(op)


class Scheduler:
    def __init__(self, database, scheduling_strategy):
        self.database = database
        self.strategy = scheduling_strategy
        self.transactions = []

    def add_transaction(self, tx):
        self.transactions.append(tx)

    def run(self, use_snapshot_read=False):
        uncommitted_writes = {}   # tx_id -> dict of pending writes

        for timestamp_counter in range(100):
            tx_id, transaction, operation = self.strategy.next_transaction_in_run(self.transactions)
            if operation == -1:
                break
            if operation == 0:
                continue

            db_records = self.database.records
            pending = uncommitted_writes.get(tx_id, {})

            if operation[0] == 'read':
                key = operation[1]
                if use_snapshot_read:
                    if f'read_{key}' in transaction.__dict__:
                        value = transaction.__dict__[f'read_{key}']
                    else:
                        value = db_records.get(key, pending.get(key, (0, None)))[1]
                else:
                    value = db_records.get(key, pending.get(key, (0, None)))[1]

                # store the read value under the appropriate attribute name
                if len(operation) == 3:
                    target_attr = f'read_{operation[2]}'
                else:
                    target_attr = f'read_{key}'
                transaction.__dict__[target_attr] = value
                print(f"transaction {transaction.tx_id} reads {value} by key {key}")

            elif operation[0] == 'write':
                key, value_spec = operation[1], operation[2]
                transform_func = lambda x: x
                if len(operation) == 4:
                    transform_func = operation[3]

                if isinstance(value_spec, str):
                    # value is the name of a previously read variable
                    written_value = transform_func(transaction.__dict__[f'read_{value_spec}'])
                elif isinstance(value_spec, int):
                    written_value = transform_func(value_spec)
                else:
                    raise RuntimeError("didn't understand you")

                pending[key] = written_value
                print(f"transaction {transaction.tx_id} writes {written_value} to {key}")

            elif operation[0] == 'if':
                key, comparator, right_operand, if_body = operation[1], operation[2], operation[3], operation[4]
                read_value = transaction.__dict__[f'read_{key}']

                if comparator == '=':
                    compare = lambda x, y: x == y
                else:
                    compare = lambda x, y: x != y

                if isinstance(right_operand, str) and compare(read_value, transaction.__dict__[f'read_{right_operand}']):
                    print(f'transaction {tx_id} falls into if')
                    self.strategy.set_next_for_this(tx_id, transaction, if_body)
                elif isinstance(right_operand, int) and compare(read_value, right_operand):
                    print(f'transaction {tx_id} falls into if')
                    self.strategy.set_next_for_this(tx_id, transaction, if_body)

            uncommitted_writes[tx_id] = pending

            if self.strategy.need_write_globally(tx_id, transaction):
                timestamp = timestamp_counter if self.strategy.timestamp_policy == 'unique' else tx_id
                self.database.update_with(uncommitted_writes[tx_id], timestamp)
                uncommitted_writes[tx_id] = {}


class SimpleOrderedStrategy:
    def __init__(self, execution_order, flush_after_each_op=False, timestamp_policy='single'):
        self.execution_order = execution_order
        self.op_index_by_tx = {}          # tx_id -> how many operations already executed
        self.order_index = 0
        self.timestamp_policy = timestamp_policy
        self.flush_after_each_op = flush_after_each_op

    def next_transaction_in_run(self, transactions):
        if self.order_index >= len(self.execution_order):
            return -1, -1, -1

        for tx in transactions:
            if tx.tx_id == self.execution_order[self.order_index]:
                self.order_index += 1
                current = self.op_index_by_tx.get(tx.tx_id, 0)
                self.op_index_by_tx[tx.tx_id] = current + 1
                if len(tx.operations) <= current:
                    return 0, 0, 0
                return tx.tx_id, tx, tx.operations[current]

        return -1, -1, -1

    def need_write_globally(self, tx_id, tx):
        current = self.op_index_by_tx.get(tx_id, 0)
        return len(tx.operations) == current or self.flush_after_each_op

    def set_next_for_this(self, tx_id, tx, new_operations):
        current = self.op_index_by_tx.get(tx_id, 0)
        tx.operations = tx.operations[:current] + new_operations + tx.operations[current:]


def main():
    increment_by_one = lambda x: x + 1

    db = Database()

    tx1 = Transaction(1, [
        ('read', 'x', 'x_new'),
        ('read', 'y', 'y_new'),

        ('write', 'x', 1),
        ('write', 'y', 1),

        ('read', 'x'),
        ('read', 'y'),
        ('if', 'x', '!=', 'y',
            [
                ('read', 'z', 'z_new'),
                ('write', 'z', 'z_new', increment_by_one),
                ('write', 'x', 'x_new'),
                ('write', 'y', 'y_new')
            ]
        )
    ])

    tx2 = Transaction(2, [
        ('read', 'x', 'x_new'),
        ('read', 'y', 'y_new'),

        ('write', 'x', 2),
        ('write', 'y', 2),

        ('read', 'x'),
        ('read', 'y'),
        ('if', 'x', '!=', 'y',
            [
                ('read', 'z', 'z_new'),
                ('write', 'z', 'z_new', increment_by_one),
                ('write', 'x', 'x_new'),
                ('write', 'y', 'y_new')
            ]
        )
    ])

    tx3 = Transaction(3, [
        ('read', 'x'),
        ('read', 'y'),
        ('read', 'z')
    ])

    print("Printing transaction")
    print("T1:")
    tx1.print_operations()
    print("T2:")
    tx2.print_operations()
    print("T3:")
    tx3.print_operations()

    print("Run transaction")
    # Order is set here
    scheduler = Scheduler(db, SimpleOrderedStrategy(
        [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3],
        flush_after_each_op=True,
        timestamp_policy="unique")
    )
    scheduler.add_transaction(tx1)
    scheduler.add_transaction(tx2)
    scheduler.add_transaction(tx3)
    scheduler.run(use_snapshot_read=False)
    print("Final database state:", scheduler.database.get_snapshot())


if __name__ == "__main__":
    main()
