import { Event } from '@sektek/synaptik';
import { ProviderComponent } from '@sektek/utility-belt';

/**
 * Options for the SqsEventProcessor.
 *
 * @template T - The event type.
 */
export type SqsEventProcessorOptions<T extends Event = Event> = {
  /**
   * Converts the body of an SQS message into an Event. May throw or reject
   * when the body cannot be converted. Defaults to parsing the body as a JSON
   * encoded Event, which only checks that it is an Event. Provide a
   * deserializer when `T` is narrower than `Event`.
   */
  deserializer?: ProviderComponent<T, string>;
};
