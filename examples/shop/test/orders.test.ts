import { waitForFlow } from 'bullmq-settle';
import { expect, it, vi } from 'vitest';
import { createEmailProcessor, type Delivery, type Email, type Mailer } from '../src/emails.js';
import {
  completeOrder,
  createPaymentProcessor,
  placeOrder,
  type Order,
  type PaymentGateway,
} from '../src/orders.js';
import { startHarness } from './setup.js';

const ORDER: Order = { id: 'A-1', customer: 'ada@example.com', amount: 99 };

const startShop = () => {
  const harness = startHarness();
  const charge = vi.fn<PaymentGateway['charge']>().mockResolvedValue({ transactionId: 'tx-1' });
  const orders = harness.createQueue<Order, string>('orders');
  const payments = harness.createQueue<Order, { transactionId: string }>('payments');
  const emails = harness.createQueue<Email, Delivery>('emails');
  const send = vi.fn<Mailer['send']>().mockResolvedValue({ messageId: 'msg-1' });
  harness.startWorker(orders, completeOrder);
  harness.startWorker(payments, createPaymentProcessor({ charge }));
  harness.startWorker(emails, createEmailProcessor({ send }));
  return { flows: harness.createFlowProducer(), queues: [orders, payments, emails], charge, send };
};

it('confirms an order after a payment that needed a retry', async () => {
  const { flows, queues, charge, send } = startShop();
  charge.mockRejectedValueOnce(new Error('gateway timeout'));

  const confirmation = await waitForFlow(queues, await placeOrder(flows, ORDER), {
    skipDelays: true,
  });

  expect(confirmation.returnvalue).toEqual({ messageId: 'msg-1' });
  expect(confirmation.children[0]?.returnvalue).toBe('order A-1 completed');
  expect(charge).toHaveBeenCalledTimes(2);
  expect(send).toHaveBeenCalledTimes(1);
});

it('sends no confirmation when the card is declined', async () => {
  const { flows, queues, charge, send } = startShop();
  charge.mockRejectedValue(new Error('card declined'));

  const waiting = waitForFlow(queues, await placeOrder(flows, ORDER), { skipDelays: true });

  await expect(waiting).rejects.toThrow('charge-card (payments): failed, card declined');
  expect(charge).toHaveBeenCalledTimes(3);
  expect(send).not.toHaveBeenCalled();
});
