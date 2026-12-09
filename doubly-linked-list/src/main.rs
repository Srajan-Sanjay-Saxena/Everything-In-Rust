use std::fmt::Display;
use std::rc::{Weak, Rc};
use std::cell::RefCell;

type Link<T> = Option<Rc<RefCell<Node<T>>>>;

#[derive(Debug)]
struct Node<TData> {
    value: TData,
    next: Link<TData>,
    prev: Option<Weak<RefCell<Node<TData>>>>,
}

#[derive(Debug)]
struct DoublyLinkedList<TData> {
    head: Link<TData>,
}

impl<TData: Display> Display for DoublyLinkedList<TData> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut traversal_node = self.head.clone();
        let mut nodes_value_vec: Vec<String> = Vec::new();

        while let Some(curr_node) = traversal_node {
            let node = curr_node.borrow();

            nodes_value_vec.push(format!("{}", node.value));

            traversal_node = node.next.clone();
        }

        let final_printable_stuff = nodes_value_vec.join(" <-> ");
        write!(f, "{}", final_printable_stuff)
    }
}

impl<TData> DoublyLinkedList<TData> {
    fn new() -> Self {
        Self { head: None }
    }

    fn push_front(&mut self, value: TData) {
        let curr_head_node = self.head.take();

        let new_node = Rc::new(RefCell::new(Node {
            value,
            next: curr_head_node.clone(),
            prev: None,
        }));

        if let Some(old_head) = curr_head_node {
            old_head.borrow_mut().prev = Some(Rc::downgrade(&new_node));
        }

        self.head = Some(new_node);
    }

    fn push_back(&mut self, value: TData) {
        let mut traversal_node = self.head.clone();

        // Empty list
        if traversal_node.is_none() {
            self.push_front(value);
            return;
        }

        while let Some(curr_node) = traversal_node {
            let next_node = curr_node.borrow().next.clone();

            if next_node.is_none() {
                let new_node = Rc::new(RefCell::new(Node {
                    value,
                    next: None,
                    prev: Some(Rc::downgrade(&curr_node)),
                }));

                curr_node.borrow_mut().next = Some(new_node);
                return;
            }

            traversal_node = next_node;
        }
    }

    fn remove_front(&mut self) {
        let curr_head = self.head.take();

        if let Some(node) = curr_head {
            self.head = node.borrow_mut().next.take();

            if let Some(ref head_node) = self.head {
                head_node.borrow_mut().prev = None;
            }
        }
    }
}

fn main() {
    let mut list = DoublyLinkedList::new();

    list.push_front(20);
    list.push_front(10);
    list.push_back(30);
    list.push_back(40);

    println!("{}", list); // 10 <-> 20 <-> 30 <-> 40

    list.remove_front();

    println!("{}", list); // 20 <-> 30 <-> 40

    list.remove_front();

    println!("{}", list); // 30 <-> 40
}
