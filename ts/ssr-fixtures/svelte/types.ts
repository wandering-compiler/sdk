export interface Widget {
  id: string;
  name: string;
  price: number;
  createdAt: string;
}

export interface Page {
  items: Widget[];
  nextPageToken?: string;
}
