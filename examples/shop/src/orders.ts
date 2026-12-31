import type { FlowProducer, Job, JobNode } from 'bullmq';
import { EMAIL_OPTIONS } from './emails.js';

export interface Order {
  id: string;
  customer: string;
  amount: number;
}

export interface PaymentGateway {
  charge: (order: Order) => Promise<{ transactionId: string }>;
}

// A parent runs only after its children, so the confirmation is the root: it is sent after the order
// is completed, and the order is completed after the payment.
export const placeOrder = (flows: FlowProducer, order: Order): Promise<JobNode> =>
  flows.add({
    name: 'send',
    queueName: 'emails',
    data: { to: order.customer, template: 'order-confirmation' },
    opts: EMAIL_OPTIONS,
    children: [
      {
        name: 'complete-order',
        queueName: 'orders',
        data: order,
        opts: { failParentOnFailure: true },
        children: [
          {
            name: 'charge-card',
            queueName: 'payments',
            data: order,
            opts: {
              attempts: 3,
              backoff: { type: 'fixed', delay: 30_000 },
              failParentOnFailure: true,
            },
          },
        ],
      },
    ],
  });

export const createPaymentProcessor =
  (gateway: PaymentGateway) =>
  ({ data }: Job<Order, { transactionId: string }>): Promise<{ transactionId: string }> =>
    gateway.charge(data);

export const completeOrder = ({ data }: Job<Order, string>): Promise<string> =>
  Promise.resolve(`order ${data.id} completed`);
